#
# Copyright (C) 2026 DroneCAN Development Team <dronecan.org>
#
# This software is distributed under the terms of the MIT License.
#
'''
NTRIP client panel. Fetches RTCM3 correction data from an NTRIP caster and
broadcasts it on the bus as uavcan.equipment.gnss.RTCMStream messages
'''

import dronecan
from functools import partial
from PyQt6.QtWidgets import QGridLayout, QLabel, QDialog, QVBoxLayout, QGroupBox, QLineEdit, \
     QComboBox, QSpinBox, QDoubleSpinBox, QCheckBox, QPushButton
from PyQt6.QtCore import Qt, QTimer, QSettings
from logging import getLogger
from ..widgets import get_icon
from ..widgets import table_display
from . import rtcm3
import base64
import queue
import socket
import ssl
import threading
import time

__all__ = 'PANEL_NAME', 'spawn', 'get_icon'

PANEL_NAME = 'NTRIP Client'

logger = getLogger(__name__)

_singleton = None

USER_AGENT = 'NTRIP dronecan_gui_tool/1.0'
CONNECT_TIMEOUT = 10.0      # seconds
DATA_TIMEOUT = 30.0         # reconnect if the caster sends nothing for this long
RECONNECT_DELAY = 5.0       # seconds between connection attempts
GGA_INTERVAL = 10.0         # seconds between GGA sentences sent to the caster
MAX_SOURCETABLE_SIZE = 4 * 1024 * 1024
RTCM_CHUNK_SIZE = 128       # capacity of RTCMStream.data

GGA_OFF = 'Off'
GGA_MANUAL = 'Manual position'
GGA_FIX2 = 'From GNSS on the bus (Fix2)'


class NtripError(Exception):
    pass


def nmea_checksum(body):
    '''return the NMEA checksum of the text between $ and *'''
    cs = 0
    for c in body.encode('ascii'):
        cs ^= c
    return cs


def make_gga(lat_deg, lon_deg, alt_msl_m, geoid_sep_m=0.0, num_sats=12, now=None):
    '''build a NMEA GGA sentence, as required by VRS casters'''
    if now is None:
        now = time.time()
    tm = time.gmtime(now)

    def dm(value, deg_digits):
        value = abs(value)
        degrees = int(value)
        minutes = (value - degrees) * 60.0
        if round(minutes, 5) >= 60.0:
            degrees += 1
            minutes = 0.0
        return '%0*d%08.5f' % (deg_digits, degrees, minutes)

    body = 'GPGGA,%02u%02u%02u.00,%s,%s,%s,%s,1,%02u,1.0,%.2f,M,%.2f,M,,' % (
        tm.tm_hour, tm.tm_min, tm.tm_sec,
        dm(lat_deg, 2), 'N' if lat_deg >= 0 else 'S',
        dm(lon_deg, 3), 'E' if lon_deg >= 0 else 'W',
        max(0, min(99, int(num_sats))), alt_msl_m, geoid_sep_m)
    return '$%s*%02X' % (body, nmea_checksum(body))


class ChunkedDecoder:
    '''incremental decoder for HTTP chunked transfer encoding, used by some NTRIP v2 casters'''
    def __init__(self):
        self.buf = bytearray()
        self.remaining = 0      # bytes left in the current chunk
        self.skip_crlf = False  # the CRLF after a chunk still has to be consumed
        self.done = False

    def feed(self, data):
        '''add encoded data, return the decoded payload that became available'''
        self.buf.extend(data)
        out = bytearray()
        while not self.done:
            if self.remaining > 0:
                if not self.buf:
                    break
                n = min(self.remaining, len(self.buf))
                out.extend(self.buf[:n])
                del self.buf[:n]
                self.remaining -= n
                if self.remaining == 0:
                    self.skip_crlf = True
                continue
            if self.skip_crlf:
                if len(self.buf) < 2:
                    break
                del self.buf[:2]
                self.skip_crlf = False
                continue
            idx = self.buf.find(b'\r\n')
            if idx < 0:
                if len(self.buf) > 64:
                    raise NtripError('Invalid chunked encoding from caster')
                break
            size_str = bytes(self.buf[:idx]).split(b';')[0].strip()
            del self.buf[:idx + 2]
            try:
                self.remaining = int(size_str, 16)
            except ValueError:
                raise NtripError('Invalid chunked encoding from caster')
            if self.remaining == 0:
                self.done = True
        return bytes(out)


def parse_sourcetable(text):
    '''return a list of (mountpoint, description) from a caster sourcetable'''
    ret = []
    for line in text.splitlines():
        fields = line.strip().split(';')
        if len(fields) < 2 or fields[0] != 'STR' or not fields[1]:
            continue
        # STR;mountpoint;identifier;format;format-details;carrier;nav-system;network;country;lat;lon;...
        details = [f for f in (fields[2:4] + fields[6:7] + fields[8:9]) if f]
        ret.append((fields[1], ', '.join(details)))
    return sorted(ret, key=lambda x: x[0].lower())


class NtripThread(threading.Thread):
    '''
    Background thread talking to the caster. Results are passed to the GUI
    thread through self.queue as (kind, value) tuples, where kind is one of
    'status', 'error', 'data' and 'table'
    '''
    def __init__(self, host, port, mountpoint, username, password, version=1, tls=False, fetch_table=False):
        super(NtripThread, self).__init__(daemon=True, name='ntrip_client')
        self.host = host
        self.port = port
        self.mountpoint = mountpoint.lstrip('/')
        self.username = username
        self.password = password
        self.version = version
        self.tls = tls
        self.fetch_table = fetch_table
        self.queue = queue.Queue()
        self.gga = None             # latest GGA sentence, set by the GUI thread
        self._stop_event = threading.Event()
        self._sock = None

    def stop(self):
        self._stop_event.set()
        sock = self._sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                sock.close()
            except Exception:
                pass

    def stopped(self):
        return self._stop_event.is_set()

    def run(self):
        while not self.stopped():
            try:
                self.queue.put(('status', 'connecting to %s:%u' % (self.host, self.port)))
                self._connect()
                if self.fetch_table:
                    self._read_sourcetable()
                    return
                self._read_stream()
            except Exception as ex:
                if self.stopped():
                    break
                fatal = isinstance(ex, NtripError)
                self.queue.put(('error', str(ex) or ex.__class__.__name__))
                if fatal or self.fetch_table:
                    # wrong mountpoint or credentials, retrying will not help
                    return
            finally:
                self._close()
            if self._stop_event.wait(RECONNECT_DELAY):
                break

    def _close(self):
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass

    def _build_request(self):
        path = '/' if self.fetch_table else '/' + self.mountpoint
        if self.version == 2:
            lines = ['GET %s HTTP/1.1' % path,
                     'Host: %s:%u' % (self.host, self.port),
                     'Ntrip-Version: Ntrip/2.0',
                     'User-Agent: ' + USER_AGENT]
        else:
            lines = ['GET %s HTTP/1.0' % path,
                     'User-Agent: ' + USER_AGENT]
        if self.username or self.password:
            auth = base64.b64encode(('%s:%s' % (self.username, self.password)).encode('utf-8')).decode('ascii')
            lines.append('Authorization: Basic ' + auth)
        gga = self.gga
        if self.version == 2:
            if gga and not self.fetch_table:
                lines.append('Ntrip-GGA: ' + gga)
            lines.append('Connection: close')
        return ('\r\n'.join(lines) + '\r\n\r\n').encode('ascii', errors='replace')

    def _connect(self):
        sock = socket.create_connection((self.host, self.port), timeout=CONNECT_TIMEOUT)
        self._sock = sock
        if self.tls:
            sock = ssl.create_default_context().wrap_socket(sock, server_hostname=self.host)
            self._sock = sock
        sock.settimeout(1.0)
        sock.sendall(self._build_request())

        # read the response header
        buf = bytearray()
        deadline = time.monotonic() + CONNECT_TIMEOUT
        self.decoder = None
        while True:
            idx = buf.find(b'\r\n')
            if idx >= 0:
                status = bytes(buf[:idx]).decode('latin-1').strip()
                if not status.startswith('HTTP/'):
                    # NTRIP v1 style "ICY 200 OK" or "SOURCETABLE 200 OK", no header block we care about
                    self.pending = bytes(buf[idx + 2:])
                    if self.pending.startswith(b'\r\n'):
                        self.pending = self.pending[2:]
                    break
                end = buf.find(b'\r\n\r\n')
                if end >= 0:
                    headers = bytes(buf[idx + 2:end]).decode('latin-1').lower()
                    for line in headers.split('\r\n'):
                        name, _, value = line.partition(':')
                        if name.strip() == 'transfer-encoding' and 'chunked' in value:
                            self.decoder = ChunkedDecoder()
                    self.pending = bytes(buf[end + 4:])
                    break
            if len(buf) > 65536 or time.monotonic() > deadline:
                raise NtripError('No valid response from caster')
            data = self._recv()
            if data is None:
                continue
            if len(data) == 0:
                raise NtripError('Caster closed the connection without a response')
            buf.extend(data)

        parts = status.split()
        code = parts[1] if len(parts) > 1 else ''
        is_table = parts[0] == 'SOURCETABLE' or 'gnss/sourcetable' in (headers if status.startswith('HTTP/') else '')
        if code == '401':
            raise NtripError('Authentication failed (401), check username and password')
        if code != '200':
            raise NtripError('Caster refused the request: %s' % status)
        if is_table and not self.fetch_table:
            raise NtripError('Mountpoint "%s" not found on caster' % self.mountpoint)

    def _recv(self):
        '''receive data, returns None on timeout and empty bytes if the connection was closed'''
        try:
            return self._sock.recv(4096)
        except (socket.timeout, ssl.SSLWantReadError):
            return None

    def _decode(self, data):
        if self.decoder is not None:
            return self.decoder.feed(data)
        return data

    def _read_sourcetable(self):
        self.queue.put(('status', 'reading mountpoint list'))
        table = bytearray(self._decode(self.pending))
        deadline = time.monotonic() + 2 * CONNECT_TIMEOUT
        while b'ENDSOURCETABLE' not in table and not self.stopped():
            if len(table) > MAX_SOURCETABLE_SIZE or time.monotonic() > deadline:
                break
            data = self._recv()
            if data is None:
                continue
            if len(data) == 0:
                break
            table.extend(self._decode(data))
        self.queue.put(('table', parse_sourcetable(table.decode('latin-1'))))

    def _read_stream(self):
        self.queue.put(('status', 'connected to %s:%u/%s' % (self.host, self.port, self.mountpoint)))
        last_data = time.monotonic()
        last_gga = 0
        data = self._decode(self.pending)
        if data:
            self.queue.put(('data', data))
        while not self.stopped():
            now = time.monotonic()
            gga = self.gga
            if gga and now - last_gga >= GGA_INTERVAL:
                last_gga = now
                self._sock.sendall((gga + '\r\n').encode('ascii'))
            data = self._recv()
            if data is None:
                if now - last_data > DATA_TIMEOUT:
                    raise IOError('No data from caster for %u seconds' % DATA_TIMEOUT)
                continue
            if len(data) == 0:
                raise IOError('Connection closed by caster')
            last_data = now
            data = self._decode(data)
            if data:
                self.queue.put(('data', data))


class NtripPanel(QDialog):
    def __init__(self, parent, node):
        super(NtripPanel, self).__init__(parent)
        self.setWindowTitle('NTRIP Client')
        self.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)  # This is required to stop background timers!

        self._node = node
        self._thread = None         # RTCM stream thread
        self._table_thread = None   # sourcetable download thread
        self._decoder = rtcm3.RTCM3()
        self._rx_bytes = 0
        self._tx_msgs = 0
        self._rtcm_count = {}
        self._rtcm_last = {}
        self._rtcm_dt = {}
        self._fix2 = None           # (node id, lat, lon, alt msl, geoid separation, sats)
        self._fix2_time = 0
        self._settings = QSettings('dronecan', 'dronecan_gui_tool')

        layout = QVBoxLayout()

        #
        # Caster settings
        #
        self.host = QLineEdit(self)
        self.host.setPlaceholderText('e.g. rtk2go.com')
        self.port = QSpinBox(self)
        self.port.setRange(1, 65535)
        self.port.setValue(2101)
        self.tls = QCheckBox('TLS', self)
        self.version = QComboBox(self)
        self.version.addItem('NTRIP v1', 1)
        self.version.addItem('NTRIP v2', 2)
        self.mountpoint = QComboBox(self)
        self.mountpoint.setEditable(True)
        self.mountpoint.setInsertPolicy(QComboBox.InsertPolicy.NoInsert)
        self.mountpoint.setMinimumContentsLength(20)
        self.get_mountpoints = QPushButton('Get list', self)
        self.get_mountpoints.setToolTip('Download the list of mountpoints (sourcetable) from the caster')
        self.get_mountpoints.clicked.connect(self._fetch_mountpoints)
        self.username = QLineEdit(self)
        self.password = QLineEdit(self)
        self.password.setEchoMode(QLineEdit.EchoMode.Password)

        caster_group = QGroupBox('Caster', self)
        grid = QGridLayout()
        grid.addWidget(QLabel('Host', self), 0, 0)
        grid.addWidget(self.host, 0, 1, 1, 2)
        grid.addWidget(QLabel('Port', self), 1, 0)
        grid.addWidget(self.port, 1, 1)
        grid.addWidget(self.tls, 1, 2)
        grid.addWidget(QLabel('Protocol', self), 2, 0)
        grid.addWidget(self.version, 2, 1, 1, 2)
        grid.addWidget(QLabel('Mountpoint', self), 3, 0)
        grid.addWidget(self.mountpoint, 3, 1)
        grid.addWidget(self.get_mountpoints, 3, 2)
        grid.addWidget(QLabel('Username', self), 4, 0)
        grid.addWidget(self.username, 4, 1, 1, 2)
        grid.addWidget(QLabel('Password', self), 5, 0)
        grid.addWidget(self.password, 5, 1, 1, 2)
        grid.setColumnStretch(1, 1)
        caster_group.setLayout(grid)

        #
        # GGA position reporting
        #
        self.gga_source = QComboBox(self)
        for s in (GGA_OFF, GGA_MANUAL, GGA_FIX2):
            self.gga_source.addItem(s)
        self.gga_source.currentIndexChanged.connect(self._gga_source_changed)
        self.lat = QDoubleSpinBox(self)
        self.lat.setRange(-90, 90)
        self.lat.setDecimals(7)
        self.lon = QDoubleSpinBox(self)
        self.lon.setRange(-180, 180)
        self.lon.setDecimals(7)
        self.alt = QDoubleSpinBox(self)
        self.alt.setRange(-1000, 100000)
        self.alt.setDecimals(1)
        self.alt.setSuffix(' m')

        gga_group = QGroupBox('Position sent to caster (GGA)', self)
        gga_group.setToolTip('''
Network RTK (VRS) casters need to know the approximate position of the rover.
The position can be entered manually or taken from the Fix2 messages of a GNSS on the bus.
Casters serving a single base station do not need it.
''')
        grid = QGridLayout()
        grid.addWidget(QLabel('Source', self), 0, 0)
        grid.addWidget(self.gga_source, 0, 1)
        grid.addWidget(QLabel('Latitude', self), 1, 0)
        grid.addWidget(self.lat, 1, 1)
        grid.addWidget(QLabel('Longitude', self), 2, 0)
        grid.addWidget(self.lon, 2, 1)
        grid.addWidget(QLabel('Altitude MSL', self), 3, 0)
        grid.addWidget(self.alt, 3, 1)
        grid.setColumnStretch(1, 1)
        gga_group.setLayout(grid)

        #
        # Status
        #
        self.connect_button = QPushButton('Connect', self)
        self.connect_button.clicked.connect(self._toggle_connection)
        self.state = QLineEdit(self)
        self.state.setReadOnly(True)
        self.state.setText('disconnected')
        self.rx_bytes = QLineEdit(self)
        self.rx_bytes.setReadOnly(True)
        self.rx_bytes.setText('0')
        self.tx_msgs = QLineEdit(self)
        self.tx_msgs.setReadOnly(True)
        self.tx_msgs.setText('0')

        status_group = QGroupBox('Status', self)
        grid = QGridLayout()
        grid.addWidget(self.connect_button, 0, 0, 1, 2)
        grid.addWidget(QLabel('State', self), 1, 0)
        grid.addWidget(self.state, 1, 1)
        grid.addWidget(QLabel('RX Bytes', self), 2, 0)
        grid.addWidget(self.rx_bytes, 2, 1)
        grid.addWidget(QLabel('RTCMStream sent', self), 3, 0)
        grid.addWidget(self.tx_msgs, 3, 1)
        grid.setColumnStretch(1, 1)
        status_group.setLayout(grid)

        #
        # Received RTCM messages
        #
        self.rtcm_table = table_display.TableDisplay(['RTCM_ID', 'Len', 'Count', 'Rate(Hz)'], expire_time=60.0)
        rtcm_group = QGroupBox('RTCM messages from caster', self)
        rtcm_layout = QVBoxLayout()
        rtcm_layout.addWidget(self.rtcm_table)
        rtcm_group.setLayout(rtcm_layout)
        rtcm_group.setToolTip('''
RTCM3 messages received from the caster. Each complete message is broadcast on the bus
as RTCMStream. Use the RTK Panel to check that the GNSS reaches RTK Float or RTK Fixed.
''')

        layout.addWidget(caster_group)
        layout.addWidget(gga_group)
        layout.addWidget(status_group)
        layout.addWidget(rtcm_group, 1)
        self.setLayout(layout)
        self.resize(420, 700)

        self._load_settings()
        self._gga_source_changed()

        self._handlers = [node.add_handler(dronecan.uavcan.equipment.gnss.Fix2, self._handle_Fix2)]

        self._timer = QTimer(self)
        self._timer.timeout.connect(self._poll)
        self._timer.start(50)

    #
    # Settings
    #
    def _load_settings(self):
        s = self._settings
        try:
            self.host.setText(str(s.value('ntrip/host', '')))
            self.port.setValue(int(s.value('ntrip/port', 2101)))
            self.tls.setChecked(str(s.value('ntrip/tls', 'false')).lower() == 'true')
            self.version.setCurrentIndex(max(0, self.version.findData(int(s.value('ntrip/version', 1)))))
            self.mountpoint.setEditText(str(s.value('ntrip/mountpoint', '')))
            self.username.setText(str(s.value('ntrip/username', '')))
            self.gga_source.setCurrentIndex(max(0, self.gga_source.findText(str(s.value('ntrip/gga_source', GGA_OFF)))))
            self.lat.setValue(float(s.value('ntrip/lat', 0.0)))
            self.lon.setValue(float(s.value('ntrip/lon', 0.0)))
            self.alt.setValue(float(s.value('ntrip/alt', 0.0)))
        except Exception as ex:
            logger.warning('Could not load NTRIP settings: %s', ex)

    def _save_settings(self):
        # the password is deliberately not stored
        s = self._settings
        s.setValue('ntrip/host', self.host.text().strip())
        s.setValue('ntrip/port', self.port.value())
        s.setValue('ntrip/tls', 'true' if self.tls.isChecked() else 'false')
        s.setValue('ntrip/version', self.version.currentData())
        s.setValue('ntrip/mountpoint', self.mountpoint.currentText().strip())
        s.setValue('ntrip/username', self.username.text())
        s.setValue('ntrip/gga_source', self.gga_source.currentText())
        s.setValue('ntrip/lat', self.lat.value())
        s.setValue('ntrip/lon', self.lon.value())
        s.setValue('ntrip/alt', self.alt.value())

    #
    # Connection handling
    #
    def _make_thread(self, fetch_table):
        host = self.host.text().strip()
        if not host:
            self.state.setText('no caster host given')
            return None
        mountpoint = self.mountpoint.currentText().strip()
        if not fetch_table and not mountpoint:
            self.state.setText('no mountpoint given')
            return None
        return NtripThread(host, self.port.value(), mountpoint,
                           self.username.text(), self.password.text(),
                           version=self.version.currentData(), tls=self.tls.isChecked(),
                           fetch_table=fetch_table)

    def _toggle_connection(self):
        if self._thread is not None:
            self._disconnect()
            self.state.setText('disconnected')
            return
        if self._node.is_anonymous:
            self.state.setText('local node ID is not set, cannot send RTCMStream')
            return
        thread = self._make_thread(False)
        if thread is None:
            return
        self._save_settings()
        self._decoder = rtcm3.RTCM3()
        self._rx_bytes = 0
        self._tx_msgs = 0
        self._rtcm_count = {}
        self._rtcm_last = {}
        self._rtcm_dt = {}
        self.rx_bytes.setText('0')
        self.tx_msgs.setText('0')
        self._thread = thread
        self._update_gga()
        thread.start()
        self.connect_button.setText('Disconnect')
        self._set_caster_enabled(False)

    def _disconnect(self):
        if self._thread is not None:
            self._thread.stop()
            self._thread = None
        self.connect_button.setText('Connect')
        self._set_caster_enabled(True)

    def _set_caster_enabled(self, enabled):
        for w in (self.host, self.port, self.tls, self.version, self.mountpoint,
                  self.get_mountpoints, self.username, self.password):
            w.setEnabled(enabled)

    def _fetch_mountpoints(self):
        if self._table_thread is not None:
            return
        thread = self._make_thread(True)
        if thread is None:
            return
        self._table_thread = thread
        self.get_mountpoints.setEnabled(False)
        thread.start()

    def _poll(self):
        '''called at 20Hz to process the results of the background threads'''
        self._update_gga()

        thread = self._table_thread
        if thread is not None:
            for kind, value in self._drain(thread):
                if kind == 'table':
                    self._set_mountpoints(value)
                elif kind in ('status', 'error'):
                    self.state.setText(value)
            if not thread.is_alive() and thread.queue.empty():
                self._table_thread = None
                self.get_mountpoints.setEnabled(self._thread is None)

        thread = self._thread
        if thread is not None:
            for kind, value in self._drain(thread):
                if kind == 'data':
                    self._handle_data(value)
                elif kind == 'status':
                    self.state.setText(value)
                elif kind == 'error':
                    if thread.is_alive():
                        value += ', retrying'
                    self.state.setText(value)
            if not thread.is_alive() and thread.queue.empty():
                # the thread gave up, the reason is shown in the state field
                self._disconnect()

    @staticmethod
    def _drain(thread):
        items = []
        try:
            while len(items) < 200:
                items.append(thread.queue.get_nowait())
        except queue.Empty:
            pass
        return items

    def _set_mountpoints(self, table):
        current = self.mountpoint.currentText()
        self.mountpoint.clear()
        for idx, (name, description) in enumerate(table):
            self.mountpoint.addItem(name)
            self.mountpoint.setItemData(idx, description, Qt.ItemDataRole.ToolTipRole)
        if current:
            self.mountpoint.setEditText(current)
        self.state.setText('caster has %u mountpoints' % len(table))

    #
    # RTCM handling
    #
    def _handle_data(self, data):
        '''decode data from the caster and forward complete RTCM3 messages to the bus'''
        self._rx_bytes += len(data)
        self.rx_bytes.setText('%u' % self._rx_bytes)
        for b in data:
            if not self._decoder.read(chr(b)):
                continue
            pkt = bytes(self._decoder.get_packet())
            self._send_rtcm(pkt)
            self._update_table(self._decoder.get_packet_ID(), len(pkt))
        self.tx_msgs.setText('%u' % self._tx_msgs)

    def _send_rtcm(self, pkt):
        '''broadcast one RTCM3 message, split over as many RTCMStream messages as required'''
        for ofs in range(0, len(pkt), RTCM_CHUNK_SIZE):
            msg = dronecan.uavcan.equipment.gnss.RTCMStream()
            msg.protocol_id = msg.PROTOCOL_ID_RTCM3
            msg.data = bytearray(pkt[ofs:ofs + RTCM_CHUNK_SIZE])
            try:
                self._node.broadcast(msg)
                self._tx_msgs += 1
            except Exception as ex:
                self.state.setText('RTCMStream send failed: %s' % ex)
                return

    def _update_table(self, pkt_id, pkt_len):
        now = time.monotonic()
        count = self._rtcm_count.get(pkt_id, 0) + 1
        self._rtcm_count[pkt_id] = count
        rate_str = ''
        last = self._rtcm_last.get(pkt_id)
        if last is not None:
            dt = now - last
            if pkt_id in self._rtcm_dt:
                dt = 0.7 * self._rtcm_dt[pkt_id] + 0.3 * dt
            self._rtcm_dt[pkt_id] = dt
            if dt > 0:
                rate_str = '%.2f' % (1.0 / dt)
        self._rtcm_last[pkt_id] = now
        self.rtcm_table.update(pkt_id, [pkt_id, pkt_len, count, rate_str])

    #
    # GGA handling
    #
    def _gga_source_changed(self):
        manual = self.gga_source.currentText() == GGA_MANUAL
        for w in (self.lat, self.lon, self.alt):
            w.setEnabled(manual)

    def _handle_Fix2(self, msg):
        m = msg.message
        if m.status < m.STATUS_2D_FIX:
            return
        nodeid = msg.transfer.source_node_id
        now = time.monotonic()
        if self._fix2 is not None and self._fix2[0] != nodeid and now - self._fix2_time < 5.0:
            # stick to one GNSS as long as it keeps reporting a fix
            return
        self._fix2_time = now
        self._fix2 = (nodeid,
                      m.latitude_deg_1e8 * 1e-8,
                      m.longitude_deg_1e8 * 1e-8,
                      m.height_msl_mm * 1e-3,
                      (m.height_ellipsoid_mm - m.height_msl_mm) * 1e-3,
                      m.sats_used)

    def _update_gga(self):
        '''update the GGA sentence used by the stream thread'''
        source = self.gga_source.currentText()
        gga = None
        if source == GGA_MANUAL:
            gga = make_gga(self.lat.value(), self.lon.value(), self.alt.value())
        elif source == GGA_FIX2 and self._fix2 is not None:
            _, lat, lon, alt, sep, sats = self._fix2
            if not self.lat.hasFocus():
                self.lat.setValue(lat)
                self.lon.setValue(lon)
                self.alt.setValue(alt)
            gga = make_gga(lat, lon, alt, sep, sats)
        if self._thread is not None:
            self._thread.gga = gga

    #
    # Shutdown
    #
    def _cleanup(self):
        global _singleton
        if _singleton is self:
            _singleton = None
        self._timer.stop()
        for t in (self._thread, self._table_thread):
            if t is not None:
                t.stop()
        self._thread = None
        self._table_thread = None
        for h in self._handlers:
            h.remove()
        self._handlers = []

    def closeEvent(self, event):
        try:
            self._save_settings()
        except Exception as ex:
            logger.warning('Could not save NTRIP settings: %s', ex)
        self._cleanup()
        super(NtripPanel, self).closeEvent(event)


def spawn(parent, node):
    global _singleton
    if _singleton is None:
        _singleton = NtripPanel(parent, node)

    _singleton.show()
    _singleton.raise_()
    _singleton.activateWindow()

    return _singleton


get_icon = partial(get_icon, 'fa6s.satellite-dish')
