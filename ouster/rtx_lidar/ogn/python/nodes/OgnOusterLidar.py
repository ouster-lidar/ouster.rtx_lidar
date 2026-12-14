import numpy as np
import omni.graph.core as og
import omni.timeline
import omni.replicator.core as rep

import socket
import queue
import re
import threading
import time

from ouster.sdk.core import (SensorInfo, LidarFrame, LidarMode, HeaderType, PacketFormat,
                             OperatingMode, UDPProfileLidar, UDPProfileIMU, TimestampMode,
                             XYZLut, frame_to_packets)
from ouster.sdk._bindings.client import PacketType

from ouster.rtx_lidar.extension import HttpServer
from ouster.rtx_lidar.osf_recording import OsfRecording
from ouster.rtx_lidar.rotation_accumulator import (GMO_MAGIC, create_rotation_accumulator, parse_gmo,
                                                    schema_defines)


class OgnOusterLidarInternalState:
    """Per-node internal state for the Ouster Lidar OGN node."""

    def __init__(self):
        self.initialized = False
        self.sensor_info = None
        self.render_product = None
        self.render_product_path = None
        self.annotator = None
        self.frame_id = 0
        self.pkt_count = 0
        self.scan = None
        self.accumulator = None
        self.http_server = None
        self.http_server_error = ""
        self.sock_lidar = None
        self.sock_imu = None
        self.packet_queue = None
        self.packet_sender_stop = None
        self.packet_sender_thread = None
        self.partial_rotations = 0
        self.warned_partial_rotation = False
        self.recording = OsfRecording()
        self.extrinsic_pending = True  # take sensor_info.extrinsic from the next published rotation
        self.max_returns = 1
        # Point cloud for outputs:dataPtr (Isaac Debug Draw Point Cloud). DebugDrawPointCloud
        # dereferences the raw pointer, so this array is only ever replaced in the compute() that
        # publishes the new pointer and is never freed on teardown/reinit while the output may
        # still point at it.
        self.debug_points = None
        self.xyz_lut = None
        self.meters_per_unit = 1.0
        # Track last config to detect changes
        self._last_sensor_path = None
        self._last_sensor_variant = None
        self._last_udp_dest = None
        self._last_udp_port_lidar = None
        self._last_udp_port_imu = None
        self._last_http_addr = None
        self._last_http_port = None
        self._last_enabled = None

    def needs_reinit(self, sensor_path, sensor_variant, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port, enabled):
        return (self._last_sensor_path != sensor_path or
                self._last_sensor_variant != sensor_variant or
                self._last_udp_port_lidar != udp_port_lidar or
                self._last_udp_port_imu != udp_port_imu or
                self._last_http_addr != http_addr or
                self._last_http_port != http_port)

    def config_changed_runtime(self, udp_dest, enabled):
        """Check if runtime-changeable config has changed."""
        return (self._last_udp_dest != udp_dest or
                self._last_enabled != enabled)

    def save_config(self, sensor_path, sensor_variant, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port, enabled):
        self._last_sensor_path = sensor_path
        self._last_sensor_variant = sensor_variant
        self._last_udp_dest = udp_dest
        self._last_udp_port_lidar = udp_port_lidar
        self._last_udp_port_imu = udp_port_imu
        self._last_http_addr = http_addr
        self._last_http_port = http_port
        self._last_enabled = enabled


class OgnOusterLidar:
    """Ouster RTX Lidar streaming node for OmniGraph ActionGraph."""

    @staticmethod
    def internal_state():
        return OgnOusterLidarInternalState()

    @staticmethod
    def _read_sensor_variant_from_prim(sensor_path):
        """Read the sensorModelConfig attribute from the sensor prim on the USD stage."""
        import omni.usd
        stage = omni.usd.get_context().get_stage()
        if stage is None:
            print("No USD stage found, cannot read sensor variant")
            return None
        prim = stage.GetPrimAtPath(sensor_path)
        if prim.IsValid():
            variant_sets = prim.GetVariantSets()
            if variant_sets.HasVariantSet("sensor"):
                sensor_variant_set = variant_sets.GetVariantSet("sensor")
                return sensor_variant_set.GetVariantSelection()

        print("Variant set 'sensor' not found on this prim.")
        return None

    # Lidar profile field -> OmniLidar attribute names (omni:sensor:Core:*), newest first. Isaac Sim
    # 6.0 renamed reportRateBaseHz to patternFiringRateHz; both versions carry the azimuth window as
    # validStart/validEndAzimuthDeg (start/endAzimuthDeg are older names).
    _PROFILE_ATTRIBUTES = (
        ("numberOfEmitters", ("numberOfEmitters",)),
        ("maxReturns", ("maxReturns",)),
        ("scanRateBaseHz", ("scanRateBaseHz",)),
        ("reportRateBaseHz", ("patternFiringRateHz", "reportRateBaseHz")),
        ("rotationDirection", ("rotationDirection",)),
        ("scanType", ("scanType",)),
        ("startAzimuthDeg", ("validStartAzimuthDeg", "startAzimuthDeg")),
        ("endAzimuthDeg", ("validEndAzimuthDeg", "endAzimuthDeg")),
    )

    @staticmethod
    def _read_lidar_profile(prim):
        """Read the firing pattern from the live OmniLidar prim -- what the sensor actually fires.

        The Isaac RTX lidar config JSON is not used at runtime by Isaac and on 6.0 it only exists
        in the deprecated isaacsim.sensors.rtx. Verified headless on 5.1 and 6.0 for OS0 REV6/REV7,
        OS1 32/128 and OS2 (10/20 Hz, 512-2048 columns): every field below is present on the prim
        and equals the shipped JSON, apart from that JSON bug.

        For each field the first name with an *authored* value wins, then the first with any value
        (schema fallback). Authored-first matters on 6.0 with a 5.1-authored asset such as the OS0 in
        Lidar_Reflective_Room-minimal.usd: it authors reportRateBaseHz=10240 while
        patternFiringRateHz resolves to the 6.0 schema fallback 36000 (3600 columns). The azimuth
        window is unauthored on every Ouster asset, so its schema fallback (0/360) is what the model
        uses.
        """
        profile, missing = {}, []
        for key, names in OgnOusterLidar._PROFILE_ATTRIBUTES:
            attrs = [prim.GetAttribute(f"omni:sensor:Core:{name}") for name in names]
            attrs = [attr for attr in attrs if attr.IsValid() and attr.Get() is not None]
            authored = [attr for attr in attrs if attr.HasAuthoredValue()]
            if authored or attrs:
                profile[key] = (authored or attrs)[0].Get()
            else:
                missing.append("/".join(names))
        # One emitter state per "omni:sensor:Core:emitterState:<sNNN>:..." attribute group (6.0
        # applies an OmniSensorGenericLidarCoreEmitterStateAPI instance per state; 5.1 has no
        # emitterStateCount attribute on the prim).
        profile["emitterStateCount"] = len({name.split(":")[4] for name in prim.GetPropertyNames()
                                            if name.startswith("omni:sensor:Core:emitterState:")})
        for key in ("azimuthDeg", "elevationDeg"):
            value = prim.GetAttribute(f"omni:sensor:Core:emitterState:s001:{key}").Get()
            if value is None or len(value) == 0:
                missing.append(f"emitterState:s001:{key}")
            else:
                profile[key] = list(value)
        if missing:
            raise ValueError(f"OmniLidar {prim.GetPath()} lacks omni:sensor:Core attributes: {', '.join(missing)}")
        return profile

    _OUSTER_REV7_MODELS = (
        (0, 90.0, "840-104681-C"),
        (1, 45.0, "840-104682-C"),
        (2, 22.5, "840-104683-C"),
    )

    @staticmethod
    def _product_identity(elevation_deg, num_channels, sensor_variant=None):
        """Return (prod_line, prod_pn) of the REV7 Ouster whose vertical FOV the OmniLidar fires.

        The model comes from the prim's beam elevation table, not from its name: the elevation span
        is 89.0 deg for every Isaac OS0 config, 42.4 (128ch) / 44.2 (32ch) for OS1 and 21.9 for
        OS2, on 5.1 and 6.0, REV6 and REV7 alike, so the nearest nominal FOV is unambiguous.
        prod_line follows real metadata ("OS-1-128"); SensorInfo.get_product_info() parses it to
        form factor "OS1", beam config "U". 128-beam sensors are uniform and carry no beam-config
        suffix; fewer beams get "-U" when the elevations are evenly spaced (the only sub-128 asset
        Isaac ships, OS1 REV6 32ch, is uniform). Gradient and above/below-horizon layouts are not
        told apart, so no suffix is guessed for them.
        """
        elevation = np.sort(np.asarray(elevation_deg, dtype=np.float64))
        span = float(elevation[-1] - elevation[0])
        model, _, prod_pn = min(OgnOusterLidar._OUSTER_REV7_MODELS, key=lambda m: abs(m[1] - span))
        prod_line = f"OS-{model}-{num_channels}"
        if num_channels < 128 and np.ptp(np.diff(elevation)) < 0.05:
            prod_line += "-U"
        # The asset's variant names the model too ("OS1_REV7_128ch10hz1024res"); a mismatch means
        # the prim was edited or re-parented, and the fired geometry is what clients need to match.
        named = re.search(r"OS([0-2])", sensor_variant or "")
        if named and int(named.group(1)) != model:
            print(f"[ouster.rtx_lidar] Variant '{sensor_variant}' names OS{named.group(1)} but the "
                  f"beam elevations span {span:.1f} deg (OS{model}); reporting {prod_line}")
        return prod_line, prod_pn

    @staticmethod
    def _prim_world_pose(prim):
        """world_from_sensor (4x4, metres) of `prim` from its composed USD transform.

        USD matrices are row-vector (translation in the last row) and in stage units; the result is
        column-vector and in metres, like the GMO frame poses, which equal this prim's world pose
        (see rotation_accumulator). Scale/shear is removed so the matrix is a rigid transform.
        """
        from pxr import Usd, UsdGeom
        matrix = UsdGeom.Xformable(prim).ComputeLocalToWorldTransform(Usd.TimeCode.Default())
        pose = np.array(matrix.RemoveScaleShear(), dtype=np.float64).T
        pose[:3, 3] *= UsdGeom.GetStageMetersPerUnit(prim.GetStage())
        return pose

    @staticmethod
    def _compose_sensor_info(lidar_sensor_variant, udp_port_lidar, udp_port_imu, udp_dest, sensor_path=None):
        """Build the Ouster SensorInfo from the live OmniLidar prim at {sensor_path}/sensor (Isaac Sim 5.1 / 6.0)."""
        import omni.usd
        if not sensor_path:
            raise ValueError("A sensor path is required to read the OmniLidar configuration")
        prim = omni.usd.get_context().get_stage().GetPrimAtPath(f"{sensor_path}/sensor")
        if not prim.IsValid() or prim.GetTypeName() != "OmniLidar":
            raise ValueError(f"Indexed streaming requires an OmniLidar sensor prim at {sensor_path}/sensor")
        lidar_cfg = OgnOusterLidar._read_lidar_profile(prim)
        print(f"Composing Ouster metadata for {lidar_sensor_variant or prim.GetPath()} from {prim.GetPath()}")
        if (lidar_cfg["scanType"].upper() != "ROTARY" or
                lidar_cfg["rotationDirection"] != "CW" or
                lidar_cfg["startAzimuthDeg"] != 0 or
                lidar_cfg["endAzimuthDeg"] != 360 or
                lidar_cfg["emitterStateCount"] != 1):
            raise ValueError("Indexed streaming requires a full-circle CW lidar with one emitter state")
        num_channels = lidar_cfg["numberOfEmitters"]
        max_returns = lidar_cfg["maxReturns"]
        azimuth_deg = lidar_cfg["azimuthDeg"]
        elevation_deg = lidar_cfg["elevationDeg"]
        scan_rate_hz = int(lidar_cfg["scanRateBaseHz"])
        report_rate_hz = int(lidar_cfg["reportRateBaseHz"])
        columns_per_frame = int(report_rate_hz / scan_rate_hz)

        sensor_info = SensorInfo()
        sensor_info.sn = 1234567890
        sensor_info.config.azimuth_window = [0, 360000]
        sensor_info.config.columns_per_packet = 16
        sensor_info.config.lidar_mode = LidarMode(columns_per_frame, scan_rate_hz)
        sensor_info.config.udp_port_lidar = udp_port_lidar
        sensor_info.config.udp_port_imu = udp_port_imu
        sensor_info.config.udp_port_zm = 0
        sensor_info.config.udp_dest = udp_dest
        sensor_info.config.udp_dest_zm = ""
        sensor_info.config.operating_mode = OperatingMode.NORMAL
        sensor_info.config.udp_profile_lidar = UDPProfileLidar.RNG19_RFL8_SIG16_NIR16
        sensor_info.config.udp_profile_imu = UDPProfileIMU.LEGACY
        sensor_info.config.timestamp_mode = TimestampMode.TIME_FROM_INTERNAL_OSC
        sensor_info.beam_altitude_angles = np.array(elevation_deg, dtype=np.float64)
        sensor_info.beam_azimuth_angles = np.array(azimuth_deg, dtype=np.float64)
        sensor_info.beam_to_lidar_transform = np.eye(4, dtype=np.float64)
        sensor_info.build_date = "2022-12-23T22:27:12Z"
        sensor_info.fw_rev = "v3.0.0-beta.2-23-gdbfc6371c"
        sensor_info.image_rev = "ousteros-image-prod-bootes-v3.0.0-beta.2+20221223222646"
        sensor_info.init_id = 7777777
        sensor_info.prod_line, sensor_info.prod_pn = OgnOusterLidar._product_identity(
            elevation_deg, num_channels, lidar_sensor_variant)
        sensor_info.status = "RUNNING"
        sensor_info.user_data = ""
        sensor_info.imu_to_sensor_transform = np.array(
            [[1.0, 0.0, 0.0, -2.441],
             [0.0, 1.0, 0.0, -9.725],
             [0.0, 0.0, 1.0, 7.533],
             [0.0, 0.0, 0.0, 1.0]], dtype=np.float64)
        sensor_info.lidar_to_sensor_transform = np.eye(4, dtype=np.float64)
        # sensor_to_body: the sensor's world pose (world_from_sensor, metres -- XYZLut(use_extrinsics)
        # adds its translation in metres), so clients place points in the simulation world frame.
        # SensorInfo() defaults EVERY transform to all zeros (SDK 1.0); the HTTP API strips this
        # field (it sits under "ouster-sdk"), but OSF stores it, and a zero matrix made
        # `ouster-cli ... viz` fail with "Singular matrix" at inv(body_to_world @ sensor_to_body).
        # This USD value is provisional: compute() replaces it with the simulation's own pose of
        # the first rotation after (re)init and of each recording's first scan.
        sensor_info.sensor_to_body = OgnOusterLidar._prim_world_pose(prim)
        sensor_info.lidar_origin_to_beam_origin_mm = 0.0
        sensor_info.format.column_window = [0, columns_per_frame - 1]
        sensor_info.format.columns_per_frame = columns_per_frame
        sensor_info.format.columns_per_packet = 16
        sensor_info.format.fps = scan_rate_hz
        sensor_info.format.header_type = HeaderType.STANDARD
        sensor_info.format.pixel_shift_by_row = np.rint(
            np.asarray(azimuth_deg) * columns_per_frame / 360.0).astype(int).tolist()
        sensor_info.format.imu_measurements_per_packet = 0
        sensor_info.format.imu_packets_per_frame = 0
        sensor_info.format.pixels_per_column = num_channels
        sensor_info.format.udp_profile_imu = UDPProfileIMU.LEGACY
        sensor_info.format.udp_profile_lidar = UDPProfileLidar.RNG19_RFL8_SIG16_NIR16
        sensor_info.format.zone_monitoring_enabled = False
        return sensor_info, max_returns

    @staticmethod
    def _setup_pipeline(state, sensor_path):
        """Read spherical GMO before ScanBuffer discards invalid rays and firing IDs."""
        import omni.usd
        from pxr import Sdf, UsdGeom
        prim = omni.usd.get_context().get_stage().GetPrimAtPath(f"{sensor_path}/sensor")
        state.meters_per_unit = UsdGeom.GetStageMetersPerUnit(prim.GetStage())
        for name, value in (("elementsCoordsType", "SPHERICAL"),
                            ("outputFrameOfReference", "SENSOR"),
                            ("outputMotionCompensationState", "NONCOMPENSATED")):
            prim.CreateAttribute(f"omni:sensor:Core:{name}", Sdf.ValueTypeNames.Token).Set(value)
        prim.CreateAttribute("omni:sensor:Core:skipDroppingInvalidPoints", Sdf.ValueTypeNames.Bool).Set(True)
        # Aux level (tickId/channelId/emitterId): 5.1 reads Core:auxOutputType;
        # 6.0 removed it from the schema and reads the RenderVar channels
        # attribute (what isaacsim.sensors.experimental.rtx authors). Branch on
        # the schema rather than writing both, so neither version gets an
        # unknown attribute. Verified headless: header auxType == BASIC on both.
        if schema_defines(prim, "omni:sensor:Core:auxOutputType"):
            prim.GetAttribute("omni:sensor:Core:auxOutputType").Set("BASIC")
        else:
            prim.CreateAttribute("_replicator:rendervar:GenericModelOutput:channels",
                                 Sdf.ValueTypeNames.StringArray, True).Set(["BASIC"])
        # Rotation assembly: sensor-side accumulation where the schema offers it
        # (6.0), per-frame batch stitching otherwise (5.1). Sets accumulateOutputs.
        state.accumulator = create_rotation_accumulator(
            prim, state.sensor_info.format.columns_per_frame, state.sensor_info.format.pixels_per_column,
            state.max_returns)
        # 6.0 fires at Core:patternFiringRateHz, the renamed reportRateBaseHz. A
        # 5.1-authored asset (the OS0 referenced by
        # Lidar_Reflective_Room-minimal.usd) authors only reportRateBaseHz, so
        # 6.0 falls back to the schema's 36000 Hz and, for that OS0, produced no
        # GMO elements at all (measured: 0 of 200 frames; 43776 per frame, ticks
        # 0..1023, once set to 10240). Carry the authored rate over. On 5.1 the
        # schema has no patternFiringRateHz, so this is a no-op there.
        pattern_rate = prim.GetAttribute("omni:sensor:Core:patternFiringRateHz")
        legacy_rate = prim.GetAttribute("omni:sensor:Core:reportRateBaseHz")
        if (schema_defines(prim, "omni:sensor:Core:patternFiringRateHz") and not pattern_rate.HasAuthoredValue()
                and legacy_rate.IsValid() and legacy_rate.HasAuthoredValue()):
            pattern_rate.Set(int(legacy_rate.Get()))
        state.render_product = rep.create.render_product(
            f"{sensor_path}/sensor", [1, 1],
            name="OgnOusterLidarRenderProduct",
            render_vars=["GenericModelOutput", "RtxSensorMetadata"],
        )
        state.render_product_path = state.render_product.path

        state.annotator = rep.AnnotatorRegistry.get_annotator("GenericModelOutput", device="cpu")
        state.annotator.attach([state.render_product_path])

    @staticmethod
    def _start_streaming(state, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port):
        """Initialize UDP sockets and packet sender thread.

        The sender thread reads udp_dest/udp_port_lidar/udp_port_imu LIVE from
        state.sensor_info.config on every send, not from the arguments passed
        here. This is required because the HTTP API (configure_sensor, called
        by Detect or ouster-cli) mutates state.sensor_info.config.udp_dest
        directly at runtime; a value captured once at thread spawn would go
        stale the moment an external client reconfigures the destination.
        """
        state.scan = LidarFrame(state.sensor_info)
        # Sensor-frame xyz (metres) of the staggered RANGE image; extrinsics are applied per column
        # from the accumulator's poses instead (see _update_point_cloud).
        state.xyz_lut = XYZLut(state.sensor_info, use_extrinsics=False)
        state.frame_id = 0
        state.pkt_count = 0
        if state.accumulator is not None:
            state.accumulator.reset()
        state.partial_rotations = 0
        state.packet_queue = queue.Queue()
        state.packet_sender_stop = threading.Event()

        class _SensorHolder:
            def __init__(self, si):
                self._si = si
            @property
            def sensor_info(self):
                return self._si

        holder = _SensorHolder(state.sensor_info)

        try:
            state.http_server = HttpServer(holder, http_addr, http_port, autostart=True)
            state.http_server_error = ""
        except Exception as e:
            state.http_server = None
            state.http_server_error = f"{type(e).__name__}: {e}"
            # HTTP bind failed. UDP sockets are intentionally not created.
            # Ensure we don't enqueue packets while streaming isn't running.
            state.packet_queue = None
            state.packet_sender_stop = None
            return

        state.sock_lidar = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        state.sock_imu = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        def _sender_loop(pkt_queue, stop_event, sock_l, sock_i, state_ref):
            last_ts = None
            while True:
                item = pkt_queue.get()
                if item is None or stop_event.is_set():
                    break
                pkt_type, payload, host_ts = item
                if last_ts is not None:
                    delta_ns = max(0, host_ts - last_ts)
                    deadline = time.perf_counter() + delta_ns * 1e-9
                    while not stop_event.is_set():
                        if deadline - time.perf_counter() <= 0:
                            break
                        time.sleep(min(deadline - time.perf_counter(), 0.01))
                    if stop_event.is_set():
                        break
                try:
                    cfg = state_ref.sensor_info.config
                    dest = cfg.udp_dest
                    if pkt_type == PacketType.Lidar:
                        sock_l.sendto(payload, (dest, cfg.udp_port_lidar))
                    elif pkt_type == PacketType.Imu:
                        sock_i.sendto(payload, (dest, cfg.udp_port_imu))
                    state_ref.pkt_count += 1
                except OSError:
                    break
                last_ts = host_ts

        state.packet_sender_thread = threading.Thread(
            target=_sender_loop,
            args=(state.packet_queue, state.packet_sender_stop,
                  state.sock_lidar, state.sock_imu, state),
            daemon=True,
        )
        state.packet_sender_thread.start()

    @staticmethod
    def _stop_streaming(state):
        """Tear down streaming resources."""
        if state.packet_sender_stop is not None:
            state.packet_sender_stop.set()
        if state.packet_queue is not None:
            state.packet_queue.put(None)
        if state.packet_sender_thread is not None:
            state.packet_sender_thread.join(timeout=1.0)
            state.packet_sender_thread = None
        state.packet_queue = None
        state.packet_sender_stop = None

        if state.sock_lidar is not None:
            state.sock_lidar.close()
            state.sock_lidar = None
        if state.sock_imu is not None:
            state.sock_imu.close()
            state.sock_imu = None

        if state.http_server is not None:
            state.http_server.stop()
            state.http_server = None

        state.recording.finalize()
        state.scan = None
        state.frame_id = 0
        state.pkt_count = 0

    @staticmethod
    def _teardown_pipeline(state):
        """Detach annotator and destroy render product."""
        if state.annotator and state.render_product_path:
            try:
                state.annotator.detach([state.render_product_path])
            except Exception:
                pass
        state.annotator = None
        state.accumulator = None
        if state.render_product:
            state.render_product.destroy()
        state.render_product = None
        state.render_product_path = None

    @staticmethod
    def compute(db) -> bool:
        from ouster.rtx_lidar.ogn.OgnOusterLidarDatabase import OgnOusterLidarDatabase
        per_node_data = OgnOusterLidarDatabase.PER_NODE_DATA.get(db.node.node_id(), {})
        state = per_node_data.get("state")
        if state is None:
            state = OgnOusterLidarInternalState()
            per_node_data["state"] = state

        sensor_path = db.inputs.sensorPath
        sensor_variant = db.inputs.sensorVariant
        udp_dest = db.inputs.udpDest
        udp_port_lidar = db.inputs.udpPortLidar
        udp_port_imu = db.inputs.udpPortImu
        http_addr = db.inputs.httpAddr
        http_port = db.inputs.httpPort
        enabled = db.inputs.enabled

        if not sensor_path:
            db.outputs.execOut = og.ExecutionAttributeState.DISABLED
            db.log_warn("OgnOusterLidar: no sensor prim path set, disabling execution")
            return False

        if not sensor_variant:
            sensor_variant = OgnOusterLidar._read_sensor_variant_from_prim(sensor_path)
            if not sensor_variant:
                db.outputs.execOut = og.ExecutionAttributeState.DISABLED
                db.log_warn(f"OgnOusterLidar: could not read sensorModelConfig from prim '{sensor_path}'")
                return False

        if not state.initialized or state.needs_reinit(
                sensor_path, sensor_variant, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port, enabled):
            if state.initialized:
                OgnOusterLidar._stop_streaming(state)
                OgnOusterLidar._teardown_pipeline(state)

            try:
                state.sensor_info, state.max_returns = OgnOusterLidar._compose_sensor_info(
                    sensor_variant, udp_port_lidar, udp_port_imu, udp_dest, sensor_path)
            except Exception as error:
                db.log_error(f"Failed to load lidar config: {error}")
                db.outputs.execOut = og.ExecutionAttributeState.DISABLED
                return False

            state.extrinsic_pending = True
            OgnOusterLidar._setup_pipeline(state, sensor_path)

            if enabled:
                OgnOusterLidar._start_streaming(state, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port)
                if state.http_server_error:
                    db.log_error(f"OgnOusterLidar: HTTP bind failed on {http_addr}:{http_port} -> {state.http_server_error}")

            state.initialized = True
            state.save_config(sensor_path, sensor_variant, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port, enabled)

        if state.config_changed_runtime(udp_dest, enabled):
            if not enabled and state.sock_lidar is not None:
                OgnOusterLidar._stop_streaming(state)
            elif enabled and state.sock_lidar is None:
                OgnOusterLidar._start_streaming(state, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port)
                if state.http_server_error:
                    db.log_error(f"OgnOusterLidar: HTTP bind failed on {http_addr}:{http_port} -> {state.http_server_error}")
            if state.sensor_info is not None:
                state.sensor_info.config.udp_dest = udp_dest
            state.save_config(sensor_path, sensor_variant, udp_dest, udp_port_lidar, udp_port_imu, http_addr, http_port, enabled)

        # --- Debug outputs, populated every tick ---
        db.outputs.httpServerError = state.http_server_error or ""
        if state.http_server is not None:
            db.outputs.httpBoundAddr = f"{http_addr}:{http_port}"
            db.outputs.lastClientAddr = state.http_server.last_client_addr
        else:
            db.outputs.httpBoundAddr = ""
            db.outputs.lastClientAddr = ""
        db.outputs.packetsSent = state.pkt_count

        if not enabled or state.annotator is None or state.scan is None:
            db.outputs.execOut = og.ExecutionAttributeState.DISABLED
            return True

        scan_data = state.annotator.get_data()
        if scan_data is None or len(scan_data) == 0:
            db.outputs.execOut = og.ExecutionAttributeState.ENABLED
            return True

        gmo = parse_gmo(scan_data)
        if gmo.magicNumber != GMO_MAGIC or gmo.numElements == 0:
            db.outputs.execOut = og.ExecutionAttributeState.ENABLED
            return True
        accumulator = state.accumulator
        if not accumulator.add(gmo):
            db.outputs.execOut = og.ExecutionAttributeState.ENABLED
            return True
        if accumulator.coverage < 1.0:
            state.partial_rotations += 1
            if not state.warned_partial_rotation:
                state.warned_partial_rotation = True
                db.log_warn(
                    f"OgnOusterLidar: published a rotation with {100 * (1 - accumulator.coverage):.0f}% of "
                    "columns zero-filled (a GMO frame was superseded before this node read it). Further partial "
                    "rotations are counted in state.partial_rotations and not logged.")

        width = int(state.sensor_info.format.columns_per_frame)
        scan_range_m, scan_intensity = accumulator.range_m, accumulator.intensity

        state.frame_id += 1
        state.scan.frame_id = state.frame_id
        state.scan.field("RANGE")[:] = np.where(scan_range_m > 0, scan_range_m * 1e+3, 0).astype(np.uint32)
        state.scan.field("REFLECTIVITY")[:] = np.clip(scan_intensity * 255.0, 0, 255).astype(np.uint8)

        fps = state.sensor_info.format.fps
        timestamps = 1e9 * (state.frame_id / fps + np.arange(width) / (width * fps))
        state.scan.timestamp[:] = timestamps
        state.scan.status[:] = 0x1
        # extrinsic = the sensor's world pose at column 0 of the first rotation after (re)init and of
        # the first scan of every OSF session -- the GMO frame pose, i.e. where the simulation cast
        # the rays from. It is fixed for the rest of the session so all its scans share one frame.
        if state.extrinsic_pending or state.recording.will_open(db.inputs.osfPath):
            state.sensor_info.sensor_to_body = accumulator.poses[0].copy()
            state.extrinsic_pending = False
        # Column poses never reach UDP clients (Ouster packets have no pose field); they matter for
        # the OSF recording and for in-process consumers of state.scan. Ouster clients place a point
        # at pose @ extrinsic @ xyz_sensor, and accumulator.poses are world_from_sensor, so the scan
        # pose is the motion since the extrinsic was taken (identity at that column): the body frame
        # is rigidly attached to the sensor and coincides with the world frame at that instant.
        # Without writePose the pose is identity and points sit at the extrinsic, i.e. they are right
        # in world coordinates for a static sensor.
        state.scan.body_to_world[:] = (accumulator.poses @ np.linalg.inv(state.sensor_info.sensor_to_body)
                              if db.inputs.writePose else np.eye(4))
        packet_count = len(state.scan.packet_timestamp)
        state.scan.packet_timestamp[:] = timestamps[np.arange(packet_count) * 16]

        packets = frame_to_packets(state.scan, PacketFormat(state.sensor_info),
                                   state.sensor_info.init_id, int(state.sensor_info.sn))
        if state.packet_queue is not None:
            for packet in packets:
                if packet.type in (PacketType.Lidar, PacketType.Imu):
                    state.packet_queue.put((
                        packet.type,
                        bytes(packet.buf),
                        packet.host_timestamp,
                    ))
        state.recording.record(db.inputs.osfPath, state.sensor_info, state.scan, db.log_error)
        OgnOusterLidar._update_point_cloud(state, db, accumulator.poses)

        db.outputs.frameId = state.frame_id
        db.outputs.execOut = og.ExecutionAttributeState.ENABLED
        return True

    @staticmethod
    def _update_point_cloud(state, db, poses):
        """Publish the rotation as world-frame points on outputs:dataPtr/bufferSize.

        Every column is placed by its own pose (world_from_sensor, metres, the same poses the OSF
        records), so a moving sensor draws without the up-to-100 ms smear a single per-rotation
        transform would give -- hence Debug Draw's Do Transform must be off. Skipped (zero cost)
        while dataPtr has no downstream connection.
        """
        if db.node.get_attribute("outputs:dataPtr").get_downstream_connection_count() == 0:
            return
        range_mm = state.scan.field("RANGE")
        xyz = state.xyz_lut(range_mm)  # (H, W, 3) sensor frame, metres
        world = np.einsum("wij,hwj->hwi", poses[:, :3, :3], xyz) + poses[None, :, :3, 3]
        points = np.ascontiguousarray(world[range_mm > 0] / state.meters_per_unit, dtype=np.float32)
        state.debug_points = points  # keeps the buffer alive until the next published rotation
        db.outputs.dataPtr = points.ctypes.data if len(points) else 0
        db.outputs.bufferSize = points.nbytes

    @staticmethod
    def release(node):
        try:
            from ouster.rtx_lidar.ogn.OgnOusterLidarDatabase import OgnOusterLidarDatabase
            per_node_data = OgnOusterLidarDatabase.PER_NODE_DATA.get(node.node_id())
            if per_node_data:
                state = per_node_data.get("state")
                if state and state.initialized:
                    OgnOusterLidar._stop_streaming(state)
                    OgnOusterLidar._teardown_pipeline(state)
                    state.initialized = False
        except Exception:
            pass
