"""Assemble Isaac Sim RTX lidar GenericModelOutput (GMO) frames into complete Ouster rotations.

The node only needs one thing from the sensor: for every rotation, an (H, W) image of first-return
range and intensity indexed by (emitter, tick) -- the staggered layout a real Ouster puts in its
packets. How that image is obtained depends on the Isaac Sim version:

* SensorRotationAccumulator (Isaac Sim 6.0+): the sensor model accumulates the rotation itself
  (omni:sensor:Core:accumulateOutputs=True) and the annotator delivers one complete rotation per
  scan period, which stays readable for several node reads.
* BatchRotationAccumulator (Isaac Sim 5.1, or any prim without accumulateOutputs): the annotator
  delivers one batch of ticks per render frame and the rotation is stitched together here.

create_rotation_accumulator() picks the implementation from the prim's schema and authors the
attribute that implementation depends on; call it before the render product is created, since the
sensor output attributes are "runtime changes not supported".
"""
import numpy as np

GMO_MAGIC = 0x4E474D4F
_FLAG_VALID = 1 << 6  # ElementFlags::VALID in GenericModelOutputTypes.h
_ACCUMULATE_OUTPUTS = "omni:sensor:Core:accumulateOutputs"

_gmo_parser = None


def parse_gmo(data):
    """Parse GenericModelOutput annotator data on Isaac Sim 5.1 and 6.0+.

    6.0 deprecates isaacsim.sensors.rtx (get_gmo_data) in favour of
    isaacsim.sensors.experimental.rtx (parse_generic_model_output_data); the
    struct fields used here are identical in both. The import is resolved once
    and cached: a failed import is not cached by Python and would re-scan
    sys.path on every tick under 5.1.
    """
    global _gmo_parser
    if _gmo_parser is None:
        try:
            from isaacsim.sensors.experimental.rtx import parse_generic_model_output_data as parser
        except ImportError:
            from isaacsim.sensors.rtx import get_gmo_data as parser
        _gmo_parser = parser
    return _gmo_parser(data)


def schema_defines(prim, name):
    """True if the prim's applied schemas define the attribute `name`.

    HasAttribute() is also true for an opinion authored against another schema
    version, e.g. a 5.1-authored asset (or a stage this node saved on 5.1, which
    carries auxOutputType=BASIC) opened in 6.0 -- exactly the case the version
    branches have to tell apart.
    """
    return bool(prim.GetPrimDefinition().GetAttributeDefinition(name))


def create_rotation_accumulator(prim, width, height, max_returns):
    """Choose the accumulation strategy for this OmniLidar prim and configure the prim for it."""
    if schema_defines(prim, _ACCUMULATE_OUTPUTS):
        accumulator_class = SensorRotationAccumulator
    else:
        accumulator_class = BatchRotationAccumulator
    accumulator_class.configure_prim(prim)
    return accumulator_class(width, height, max_returns)


# --- Sensor poses -----------------------------------------------------------------------------------
# Every GMO frame reports the sensor's world pose at the start and end of the render frame
# (frameStart/frameEnd: timestampNs, posM in metres, orientation as a unit quaternion (x, y, z, w)),
# on the same clock as the element fire times gmo.timestampNs + timeOffsetNs. Measured headless on
# 5.1 and 6.0 by driving the OS0 along a known path: both poses equal, to 0.06 um and 0.0000 deg, the
# world pose of the OmniLidar `sensor` prim set for a specific update -- they are the simulation's own
# record of where the rays were cast from. Without Motion BVH start == end (the sensor steps once per
# render frame); with Motion BVH start is the previous update's pose and end the current one. Either
# way, interpolating the firing frame's start->end pose at the column's fire time reproduces it.
# The Ouster sensor frame is the OmniLidar prim frame here (identity lidar_to_sensor_transform), so the
# 4x4 matrices are world_from_sensor, translation in metres, as LidarScan.pose expects.

class FramePose:
    """The sensor's world pose at the start (t0) and end (t1) of one render frame."""

    __slots__ = ("t0", "p0", "q0", "t1", "p1", "q1")

    def __init__(self, gmo):
        start, end = gmo.frameStart, gmo.frameEnd
        self.t0, self.p0, self.q0 = int(start.timestampNs), np.array(start.posM, float), _unit(start.orientation)
        self.t1, self.p1, self.q1 = int(end.timestampNs), np.array(end.posM, float), _unit(end.orientation)

    def at(self, times):
        return interpolate_pose(times, self.t0, self.p0, self.q0, self.t1, self.p1, self.q1)


def _unit(quaternion):
    q = np.array(quaternion, float)
    return q / np.linalg.norm(q)


def _slerp(q0, q1, fraction):
    """Spherical interpolation between unit quaternions (x, y, z, w) for an array of fractions."""
    dot = float(np.dot(q0, q1))
    if dot < 0:  # take the short way round
        q1, dot = -q1, -dot
    fraction = np.asarray(fraction, float)[:, None]
    if dot > 0.9995:  # nearly identical: lerp is exact enough and avoids dividing by sin(~0)
        q = q0 + fraction * (q1 - q0)
    else:
        theta = np.arccos(dot)
        q = (np.sin((1 - fraction) * theta) * q0 + np.sin(fraction * theta) * q1) / np.sin(theta)
    return q / np.linalg.norm(q, axis=1, keepdims=True)


def interpolate_pose(times, t0, p0, q0, t1, p1, q1):
    """Positions (N, 3) and quaternions (N, 4) at `times`, linear/slerp between two timed poses."""
    times = np.asarray(times, float)
    fraction = np.zeros_like(times) if t1 == t0 else np.clip((times - t0) / (t1 - t0), 0.0, 1.0)
    return p0 + fraction[:, None] * (p1 - p0), _slerp(q0, q1, fraction)


def pose_matrices(positions, quaternions):
    """(N, 4, 4) world_from_sensor matrices from positions (N, 3) and quaternions (N, 4) (x, y, z, w)."""
    x, y, z, w = np.asarray(quaternions, float).T
    poses = np.zeros((len(x), 4, 4))
    poses[:, 0] = np.c_[1 - 2 * (y * y + z * z), 2 * (x * y - z * w), 2 * (x * z + y * w), positions[:, 0]]
    poses[:, 1] = np.c_[2 * (x * y + z * w), 1 - 2 * (x * x + z * z), 2 * (y * z - x * w), positions[:, 1]]
    poses[:, 2] = np.c_[2 * (x * z - y * w), 2 * (y * z + x * w), 1 - 2 * (x * x + y * y), positions[:, 2]]
    poses[:, 3, 3] = 1.0
    return poses


class RotationAccumulator:
    """Turns a stream of GMO frames into complete rotations.

    After add() returns True, `range_m` and `intensity` hold the newest rotation as (H, W) float32
    images (0 = no return), `coverage` the fraction of its columns that data reached, `poses` the
    (W, 4, 4) world_from_sensor pose of each column at its fire time, and `pose_exact_fraction` the
    fraction of columns whose pose comes from the render frame that fired them (the rest are
    interpolated between neighbouring frame poses).
    """

    def __init__(self, width, height, max_returns):
        self.width = int(width)
        self.height = int(height)
        self.max_returns = max(1, int(max_returns))
        self.range_m = None
        self.intensity = None
        self.coverage = 1.0
        self.poses = None
        self.pose_exact_fraction = 1.0
        self._last_key = None

    @staticmethod
    def configure_prim(prim):
        """Author the sensor attributes this strategy relies on (before the render product exists)."""
        raise NotImplementedError

    def reset(self):
        """Forget any partial rotation, e.g. when streaming restarts or sim time jumps back."""
        self._last_key = None

    def add(self, gmo):
        """Feed one parsed GMO frame; return True if a new rotation was published."""
        # The annotator keeps returning its latest frame until the sensor produces a new one.
        key = (int(gmo.frameId), int(gmo.timestampNs))
        if key == self._last_key:
            return False
        if self._last_key is not None and key[1] < self._last_key[1]:
            self.reset()  # timeline stopped/rewound
        self._last_key = key
        return self._add_frame(gmo)

    def _add_frame(self, gmo):
        raise NotImplementedError

    def _publish(self, range_m, intensity, coverage, poses, pose_exact_fraction):
        self.range_m = range_m
        self.intensity = intensity
        self.coverage = float(coverage)
        self.poses = poses
        self.pose_exact_fraction = float(pose_exact_fraction)

    @staticmethod
    def _mask_invalid(distance, intensity, flags):
        """Zero range and intensity for returns the model flags invalid (dropped/no hit)."""
        valid = ((flags & _FLAG_VALID) != 0) & np.isfinite(distance) & (distance > 0)
        return (np.where(valid, distance, 0).astype(np.float32),
                np.where(valid, np.nan_to_num(intensity), 0).astype(np.float32))


class SensorRotationAccumulator(RotationAccumulator):
    """Isaac Sim 6.0+: the sensor model accumulates each rotation (accumulateOutputs=True).

    Measured headless on 6.0 (Lidar_Reflective_Room-minimal.usd, OS0 1024x10, 2 returns): one fresh
    GMO per 100 ms of sim time, each exactly one rotation -- ticks 0..W-1, timeOffsetNs rising
    monotonically from ~1 us to 99.9 ms, including the first rotation after play -- repeated by the
    annotator for ~6 node reads. A superseded frame therefore no longer costs columns: the
    batch path lost 18-49 frames per 600 updates in the same scene, this path none.

    The buffer is dense (tick, emitter, return) and is decoded by POSITION, not by tickId: for
    ticks 0..170 the (emitter 0, slot 0) element carries tickId 853+k (the start of the rotation's
    last render frame) while its data belongs at tick k. Placed by position every valid return lands
    within 0.041 deg of the model azimuth; placed by the reported tickId those 171 returns were
    60 deg off. The layout check below tolerates exactly that mislabel and nothing else.

    Poses: frameStart/frameEnd of an accumulated buffer describe only its LAST render frame (span
    16.7 ms, ticks 853..1023 at 1024x10 on 60 Hz) -- with or without Motion BVH. Columns fired in that
    frame get exact poses; earlier columns are interpolated between the previous rotation's end pose
    and the last frame's start pose, the only other sensor poses the simulation reports.
    """

    def __init__(self, width, height, max_returns):
        super().__init__(width, height, max_returns)
        self._previous_end = None  # (t, p, q): end pose of the previous rotation's last frame

    @staticmethod
    def configure_prim(prim):
        prim.GetAttribute(_ACCUMULATE_OUTPUTS).Set(True)

    def reset(self):
        super().reset()
        self._previous_end = None

    def _column_poses(self, times, frame):
        in_last_frame = times >= frame.t0
        positions, quaternions = np.empty((self.width, 3)), np.empty((self.width, 4))
        positions[in_last_frame], quaternions[in_last_frame] = frame.at(times[in_last_frame])
        earlier = ~in_last_frame
        rotation_period = times.max() - times.min()
        previous = self._previous_end
        if previous is not None and times.min() - rotation_period / 2 <= previous[0] <= frame.t0:
            positions[earlier], quaternions[earlier] = interpolate_pose(
                times[earlier], previous[0], previous[1], previous[2], frame.t0, frame.p0, frame.q0)
        else:  # first rotation after play/reset, or the previous rotation was not seen
            positions[earlier], quaternions[earlier] = frame.p0, frame.q0
        return pose_matrices(positions, quaternions), np.mean(in_last_frame)

    @staticmethod
    def _offsets(gmo):
        return np.asarray(gmo.timeOffsetNs).astype(np.int64)

    @staticmethod
    def _fire_times(gmo):
        """Fire time of every element on the frame-pose clock (ns)."""
        return int(gmo.timestampNs) + np.asarray(gmo.timeOffsetNs).astype(np.int64)

    def _add_frame(self, gmo):
        shape = (self.width, self.height, self.max_returns)
        if gmo.numElements != self.width * self.height * self.max_returns:
            raise ValueError(f"Accumulated GMO has {gmo.numElements} elements, expected a full rotation "
                             f"of {shape[0]}x{shape[1]}x{shape[2]} (ticks x emitters x returns)")
        emitters = np.asarray(gmo.emitterId).reshape(shape)
        ticks = (np.asarray(gmo.tickId) % self.width).reshape(shape)
        offsets = self._offsets(gmo).reshape(shape)
        # A column the sensor never fired is all zeros in the buffer (emitterId, tickId, time offset,
        # flags). Measured in the GUI on 6.0 at 33 ms sim steps (24 Hz timeline, 10 Hz sensor): the
        # model splits a rotation into 3 render frames of 341 ticks (0..340, 341..681, 683..1023), so
        # tick 682 is never fired and the buffer holds 1023 distinct ticks; the 60 Hz split into 6
        # frames covers every tick. Such a column is a missing return (range 0) at an interpolated
        # fire time (coverage stays 1.0: nothing was lost in transit); only a handful may be missing, anything else is a layout we do not understand.
        fired = (emitters.max(axis=(1, 2)) > 0) | (offsets.max(axis=(1, 2)) > 0)
        missing = int(self.width - np.count_nonzero(fired))
        if missing > max(1, self.width // 64):
            raise ValueError(f"Accumulated GMO has {missing} of {self.width} columns never fired")
        if not np.array_equal(emitters[fired][:, :, 0],
                              np.broadcast_to(np.arange(self.height), (self.width - missing, self.height))):
            raise ValueError("Accumulated GMO is not in (tick, emitter, return) order")
        mislabelled = ticks != np.arange(self.width)[:, None, None]
        mislabelled[:, 0, 0] = False  # known 6.0 mislabel, see class docstring
        mislabelled[~fired] = False
        if np.any(mislabelled):
            raise ValueError("Accumulated GMO tick labels do not match their buffer positions")
        distance = np.asarray(gmo.z).reshape(shape)[:, :, 0]
        intensity = np.asarray(gmo.scalar).reshape(shape)[:, :, 0]
        flags = np.asarray(gmo.flags).reshape(shape)[:, :, 0]
        range_m, intensity = self._mask_invalid(distance, intensity, flags)
        # Fire time per column: its earliest emitter (the known mislabelled element carries a later
        # tick's time, so the minimum is unaffected by it).
        times = self._fire_times(gmo).reshape(shape).min(axis=(1, 2))
        if missing:
            columns = np.arange(self.width)
            times[~fired] = np.interp(columns[~fired], columns[fired], times[fired]).astype(times.dtype)
        frame = FramePose(gmo)
        poses, exact = self._column_poses(times, frame)
        self._previous_end = (frame.t1, frame.p1, frame.q1)
        self._publish(range_m.T.copy(), intensity.T.copy(), 1.0, poses, exact)  # coverage 1: nothing was lost
        return True


class BatchRotationAccumulator(RotationAccumulator):
    """Isaac Sim 5.1 (and 6.0 prims without accumulateOutputs): stitch per-frame tick batches.

    Each GMO holds the ticks fired during one render frame, dense in (tick, emitter, return) order.
    Returns are placed at [emitterId, tickId % W]. A rotation is published when tick W-1 arrives
    or, if the batch carrying it was lost, when the next rotation starts, provided MIN_COVERAGE of
    its columns were filled; columns no batch reached go out as zeros.

    Row key is emitterId: it indexes the emitterState azimuth/elevation tables the Ouster beam
    angles are built from (GMO channelId equals it, 0-based, but channelId is the detector mapping
    and 6.0's schema default table is 1-based). The first return is taken by position within each
    (tick, emitter) run, not by echoId: 6.0 BASIC reports echoId 0 for both return slots, so an
    echoId == 0 filter kept the always-invalid second slot, which then overwrote the first.
    Position rank equals echoId on 100% of a 5.1 capture.

    Poses: each batch reports its own render frame's start/end pose, so every received column's pose
    comes from the frame that fired it; columns of a lost batch are interpolated between the
    surrounding frames' poses.
    """

    # The annotator only exposes its latest frame, so when two sensor frames land between two node
    # reads the older one is lost upstream (GMO frameId steps by 2, 33.3 ms of sim time, ~171 of
    # 1024 columns): measured in Lidar_Reflective_Room-minimal.usd over 600 updates, 18-49 lost
    # frames on 6.0 and 0-19 on 5.1, uncorrelated with slow updates. Requiring full coverage
    # dropped every such rotation (6.0 streamed ~7 Hz instead of 10). 0.5 tolerates one or two
    # lost 60 Hz frames per rotation while still rejecting the partial first rotation after play.
    MIN_COVERAGE = 0.5

    def __init__(self, width, height, max_returns):
        super().__init__(width, height, max_returns)
        self._range = np.zeros((self.height, self.width), dtype=np.float32)
        self._intensity = np.zeros((self.height, self.width), dtype=np.float32)
        self._columns = np.zeros(self.width, dtype=bool)
        self._column_time = np.full(self.width, np.iinfo(np.int64).max, dtype=np.int64)
        self._column_frame = np.full(self.width, -1, dtype=np.int64)  # index into self._frames
        self._frames = []  # FramePose of every render frame that contributed to this rotation
        self._last_tick = None
        self._published = False

    @staticmethod
    def configure_prim(prim):
        # 6.0 Ouster assets author accumulateOutputs=True, which this strategy cannot consume.
        if schema_defines(prim, _ACCUMULATE_OUTPUTS):
            prim.GetAttribute(_ACCUMULATE_OUTPUTS).Set(False)

    def reset(self):
        super().reset()
        self._clear_rotation()
        self._last_tick = None

    def _clear_rotation(self):
        self._range.fill(0)
        self._intensity.fill(0)
        self._columns.fill(False)
        self._column_time.fill(np.iinfo(np.int64).max)
        self._column_frame.fill(-1)
        self._frames = []
        self._published = False

    def _publish_rotation(self):
        poses, exact = self._column_poses()
        self._publish(self._range.copy(), self._intensity.copy(), np.mean(self._columns), poses, exact)
        self._published = True

    def _column_poses(self):
        """Pose of each column at its fire time, from the render frame that fired it."""
        positions, quaternions = np.empty((self.width, 3)), np.empty((self.width, 4))
        for index, frame in enumerate(self._frames):
            columns = self._column_frame == index
            if np.any(columns):
                positions[columns], quaternions[columns] = frame.at(self._column_time[columns])
        received = self._column_frame >= 0
        missing = ~received
        if np.any(missing):
            # Columns of a lost batch: nominal fire times from a linear fit over the received
            # columns, poses interpolated between the surrounding frames' poses.
            columns = np.flatnonzero(received)
            slope, offset = np.polyfit(columns, self._column_time[columns].astype(float), 1)
            positions[missing], quaternions[missing] = self._interpolate_frames(offset + slope * np.flatnonzero(missing))
        return pose_matrices(positions, quaternions), np.mean(received)

    def _interpolate_frames(self, times):
        keys = sorted([(f.t0, f.p0, f.q0) for f in self._frames] + [(f.t1, f.p1, f.q1) for f in self._frames],
                      key=lambda key: key[0])
        upper = np.clip(np.searchsorted([key[0] for key in keys], times), 1, len(keys) - 1)
        positions, quaternions = np.empty((len(times), 3)), np.empty((len(times), 4))
        for j in np.unique(upper):
            chosen = upper == j
            (t0, p0, q0), (t1, p1, q1) = keys[j - 1], keys[j]
            positions[chosen], quaternions[chosen] = interpolate_pose(times[chosen], t0, p0, q0, t1, p1, q1)
        return positions, quaternions

    @staticmethod
    def _fire_times(gmo):
        """Fire time of every element on the frame-pose clock (ns)."""
        return int(gmo.timestampNs) + np.asarray(gmo.timeOffSetNs).astype(np.int64)

    def _add_frame(self, gmo):
        emitters = np.asarray(gmo.emitterId)
        ticks = np.asarray(gmo.tickId)
        distance = np.asarray(gmo.z)
        intensity = np.asarray(gmo.scalar)
        flags = np.asarray(gmo.flags)
        times = self._fire_times(gmo)
        if any(values.size != gmo.numElements for values in (emitters, ticks, distance, intensity, flags, times)):
            raise ValueError("GMO requires BASIC auxiliary data with one firing ID per element")
        if np.any(emitters >= self.height):
            raise ValueError("GMO firing IDs do not match the advertised sensor dimensions")
        ticks = ticks % self.width
        run_key = ticks.astype(np.int64) * self.height + emitters
        run_start = np.r_[True, run_key[1:] != run_key[:-1]]
        position = np.arange(run_key.size)
        first = position == np.maximum.accumulate(np.where(run_start, position, 0))
        emitters, ticks, times = emitters[first], ticks[first], times[first]
        distance, intensity = self._mask_invalid(distance[first], intensity[first], flags[first])
        frame = FramePose(gmo)

        published = False
        for indices in np.split(np.arange(ticks.size), np.flatnonzero(ticks[1:] < ticks[:-1]) + 1):
            if not indices.size:
                continue
            segment_ticks = ticks[indices]
            if self._last_tick is not None and segment_ticks[0] < self._last_tick:
                # Wrapped without seeing tick W-1: the batch carrying the end of the previous
                # rotation was lost, so publish that rotation here instead.
                if not self._published and np.mean(self._columns) >= self.MIN_COVERAGE:
                    self._publish_rotation()
                    published = True
                self._clear_rotation()
            if not self._frames or self._frames[-1] is not frame:
                self._frames.append(frame)  # a frame straddling the wrap belongs to both rotations
            np.minimum.at(self._column_time, segment_ticks, times[indices])
            self._column_frame[segment_ticks] = len(self._frames) - 1
            self._range[emitters[indices], segment_ticks] = distance[indices]
            self._intensity[emitters[indices], segment_ticks] = intensity[indices]
            self._columns[segment_ticks] = True
            self._last_tick = int(segment_ticks[-1])
            if (self._last_tick == self.width - 1 and not self._published and
                    np.mean(self._columns) >= self.MIN_COVERAGE):
                self._publish_rotation()
                published = True
        return published
