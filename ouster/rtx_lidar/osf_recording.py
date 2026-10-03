"""OSF recording of the node's LidarScans (inputs:osfPath)."""
import os

import omni.kit.app
import omni.timeline
from ouster.sdk import osf


class OsfRecording:
    """Record LidarScans to .osf, one file per Play..Stop session.

    An OSF file is only valid once its writer is closed. Until then readers warn "File metadata not
    marked as valid in header" and may miss data, which is what recordings ended by quitting or by
    pressing Stop showed before the file was finalized on those events. The file is therefore
    finalized when the timeline stops, the app shuts down, the path changes, streaming stops or the
    node is released.

    The first session writes exactly `path` (overwriting an existing file); later sessions on the
    same path write `<stem>-2.osf`, `<stem>-3.osf`, ... so pressing Play again never overwrites a
    finished recording.
    """

    def __init__(self):
        self.path = ""  # file currently (or last) written
        self._base = ""
        self._session = 0
        self._failed = False
        self._writer = None
        self._subscriptions = []

    def record(self, base_path, sensor_info, scan, log_error):
        """Append `scan`, starting a recording (session) for `base_path` if none is open."""
        if base_path != self._base:  # path set, changed or cleared
            self.finalize()
            self._base, self._session, self._failed = base_path, 0, False
        if self._writer is None and self._base and not self._failed:
            self._open(sensor_info, log_error)
        if self._writer is not None:
            self._writer.save(0, scan)

    def will_open(self, base_path):
        """True if record(base_path, ...) would start a new file (a new session)."""
        if base_path != self._base:
            return bool(base_path)
        return self._writer is None and bool(self._base) and not self._failed

    def finalize(self):
        """Close the current file, making it readable; the next record() starts a new session."""
        self._subscriptions = []
        if self._writer is not None:
            self._writer.close()
            print(f"OgnOusterLidar: finished recording {self.path}")
        self._writer = None

    def _open(self, sensor_info, log_error):
        self._session += 1
        root, extension = os.path.splitext(self._base)
        path = self._base if self._session == 1 else f"{root}-{self._session}{extension or '.osf'}"
        try:
            self._writer = osf.Writer(path, sensor_info)
        except Exception as error:
            self._failed = True  # retried only when the path changes
            log_error(f"OgnOusterLidar: cannot record OSF to '{path}': {type(error).__name__}: {error}")
            return
        self.path = path
        timeline_events = omni.timeline.get_timeline_interface().get_timeline_event_stream()
        self._subscriptions = [
            timeline_events.create_subscription_to_pop_by_type(
                int(omni.timeline.TimelineEventType.STOP), lambda _event: self.finalize()),
            omni.kit.app.get_app().get_shutdown_event_stream().create_subscription_to_pop(
                lambda _event: self.finalize()),
        ]
        print(f"OgnOusterLidar: recording LidarScans to {path}")
