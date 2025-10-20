# -*- coding: UTF-8 -*-
"""
 A libaray of object for managing I/O

 Copyright 2014 Chris Corbyn <chris@w3style.co.uk>

 Licensed under the Apache License, Version 2.0 (the "License");
 you may not use this file except in compliance with the License.
 You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
"""

import os
import fcntl
import errno
import struct
import select as builtin_select
import six

#pylint: disable=C0103
def set_blocking(fd, blocking=True):
    """
    Set the given file-descriptor blocking or non-blocking.

    Returns the original blocking status.
    """
    old_flag = fcntl.fcntl(fd, fcntl.F_GETFL)
    if blocking:
        new_flag = old_flag & ~ os.O_NONBLOCK
    else:
        new_flag = old_flag | os.O_NONBLOCK

    fcntl.fcntl(fd, fcntl.F_SETFL, new_flag)

    return not bool(old_flag & os.O_NONBLOCK)


def select(read_streams, write_streams, timeout=0):
    """
    Select the streams from `read_streams` that are ready for reading, and
    streams from `write_streams` ready for writing.

    Uses `select.select()` internally but only returns two lists of ready streams.
    """
    exception_streams = []
    try:
        return builtin_select.select(
            read_streams,
            write_streams,
            exception_streams,
            timeout,
        )[0:2]
    except builtin_select.error as doh:
        # POSIX signals interrupt select()
        err_no = doh.errno
        if err_no == errno.EINTR:
            return ([], [])
        raise doh


class Stream:
    """
    Generic Stream class.

    This is a file-like abstraction on top of os.read() and os.write(), which
    add consistency to the reading of sockets and files alike.
    """
    ERRNO_RECOVERABLE = [
        errno.EINTR,
        errno.EDEADLK,
        errno.EWOULDBLOCK,
    ]

    def __init__(self, fd):
        """
        Initialize the Stream for the file descriptor `fd`.

        The `fd` object must have a `fileno()` method.
        """
        self.fd = fd
        self.buffer = b''
        self.close_requested = False
        self.closed = False

    def fileno(self):
        """
        Return the fileno() of the file descriptor.
        """
        return self.fd.fileno()

    def set_blocking(self, value):
        """Set the blocking state of the file-like object"""
        if hasattr(self.fd, 'setblocking'):
            self.fd.setblocking(value)
            return True
        return set_blocking(self.fd, value)

    def read(self, n=4096):
        """
        Return `n` bytes of data from the Stream, or None at end of stream.
        """
        while True:
            try:
                if hasattr(self.fd, 'recv'):
                    return self.fd.recv(n)
                return os.read(self.fd.fileno(), n)
            except EnvironmentError as doh:
                if doh.errno not in Stream.ERRNO_RECOVERABLE:
                    raise doh

    def write(self, data):
        """Write `data` to the Stream. Not all data may be written right away.
        Use select to find when the stream is writeable, and call do_write()
        to flush the internal buffer. Returns the number of bytes written.

        :Returns: Integer

        :param data: The stuff to write to the stream
        :type data: bytes
        """
        if not data:
            return 0

        self.buffer += data
        self.do_write()

        return len(data)

    def do_write(self):
        """
        Flushes as much pending data from the internal write buffer as possible.
        """
        while True:
            try:
                written = 0

                if hasattr(self.fd, 'send'):
                    written = self.fd.send(self.buffer)
                else:
                    written = os.write(self.fd.fileno(), self.buffer)

                self.buffer = self.buffer[written:]

                # try to close after writes if a close was requested
                if self.close_requested and len(self.buffer) == 0: #pylint: disable=C1801
                    self.close()
                return written
            except EnvironmentError as doh:
                if doh.errno not in Stream.ERRNO_RECOVERABLE:
                    raise doh

    def needs_write(self):
        """
        Returns True if the stream has data waiting to be written.
        """
        return len(self.buffer) > 0

    def close(self):
        """Close the stream"""
        self.close_requested = True

        # We don't close the fd immediately, as there may still be data pending
        # to write.
        if not self.closed and len(self.buffer) == 0: #pylint: disable=C1801
            self.closed = True
            if hasattr(self.fd, 'close'):
                self.fd.close()
            else:
                os.close(self.fd.fileno())

    def __repr__(self):
        return "{cls}({fd})".format(cls=type(self).__name__, fd=self.fd)


class Demuxer:
    """
    Wraps a multiplexed Stream to read in data demultiplexed.

    Docker multiplexes streams together when there is no PTY attached, by
    sending an 8-byte header, followed by a chunk of data.

    The first 4 bytes of the header denote the stream from which the data came
    (i.e. 0x01 = stdout, 0x02 = stderr). Only the first byte of these initial 4
    bytes is used.

    The next 4 bytes indicate the length of the following chunk of data as an
    integer in big endian format. This much data must be consumed before the
    next 8-byte header is read.
    """

    def __init__(self, stream):
        """
        Initialize a new Demuxer reading from `stream`.
        """
        self.stream = stream
        self.buffer = b''
        self.current_packet_size = None

    def fileno(self):
        """
        Returns the fileno() of the underlying Stream.

        This is useful for select() to work.
        """
        return self.stream.fileno()

    def set_blocking(self, value):
        """Set the blocking value on the stream"""
        return self.stream.set_blocking(value)

    def read(self, n=4096):
        """
        Read up to `n` bytes of data from the Stream, after demuxing.

        Less than `n` bytes of data may be returned depending on the available
        payload, but the number of bytes returned will never exceed `n`.

        Because demuxing involves scanning 8-byte headers, the actual amount of
        data read from the underlying stream may be greater than `n`.
        """
        # Read more data from underlying stream if needed
        while True:
            # If we don't know the current packet size, try to read header
            if self.current_packet_size is None:
                packet_size = self._next_packet_size(n)
                if packet_size is None:
                    # Need more data to read header
                    data = self.stream.read(n)
                    if data is None or len(data) == 0:
                        return None  # EOF
                    self.buffer += data
                    continue
                self.current_packet_size = packet_size
            
            # We know the packet size, check if we have enough data
            if len(self.buffer) >= self.current_packet_size:
                # Extract the payload
                result = self.buffer[:min(n, self.current_packet_size)]
                self.buffer = self.buffer[self.current_packet_size:]
                self.current_packet_size = None
                return result
            else:
                # Need more data to complete the packet
                data = self.stream.read(n)
                if data is None or len(data) == 0:
                    return None  # EOF
                self.buffer += data

    def write(self, data):
        """
        Delegates the the underlying Stream.
        """
        return self.stream.write(data)

    def needs_write(self):
        """
        Delegates to underlying Stream.
        """
        return self.stream.needs_write()

    def do_write(self):
        """
        Delegates to underlying Stream.
        """
        return self.stream.do_write()

    def close(self):
        """
        Delegates to underlying Stream.
        """
        return self.stream.close()

    def _next_packet_size(self, n=0):
        """
        Parse the next packet header to determine payload size.
        Returns the payload size if a complete header is available, None otherwise.
        """
        if len(self.buffer) < 8:
            return None
        
        # Extract 8-byte header
        header = self.buffer[:8]
        # First 4 bytes are stream type (we ignore this)
        # Next 4 bytes are payload length in big-endian format
        payload_length = struct.unpack('>I', header[4:8])[0]
        
        # Remove header from buffer
        self.buffer = self.buffer[8:]
        
        return payload_length

    def __repr__(self):
        return "{cls}({stream})".format(cls=type(self).__name__, stream=self.stream)


class Pump:
    """
    Stream pump class.

    A Pump wraps two Streams, reading from one and and writing its data into
    the other, much like a pipe but manually managed.

    This abstraction is used to facilitate piping data between the file
    descriptors associated with the tty and those associated with a container's
    allocated pty.

    Pumps are selectable based on the 'read' end of the pipe.
    """

    def __init__(self,
                 from_stream,
                 to_stream,
                 wait_for_output=True,
                 propagate_close=True):
        """
        Initialize a Pump with a Stream to read from and another to write to.

        `wait_for_output` is a flag that says that we need to wait for EOF
        on the from_stream in order to consider this pump as "done".
        """
        self.from_stream = from_stream
        self.to_stream = to_stream
        self.eof = False
        self.wait_for_output = wait_for_output
        self.propagate_close = propagate_close

    def fileno(self):
        """
        Returns the `fileno()` of the reader end of the Pump.

        This is useful to allow Pumps to function with `select()`.
        """
        return self.from_stream.fileno()

    def set_blocking(self, value):
        """Set the blocking state of the from-stream"""
        return self.from_stream.set_blocking(value)

    def flush(self, n=4096):
        """
        Flush `n` bytes of data from the reader Stream to the writer Stream.

        Returns the number of bytes that were actually flushed. A return value
        of zero is not an error.

        If EOF has been reached, `None` is returned.
        """
        try:
            read = self.from_stream.read(n)

            if read is None or len(read) == 0: #pylint: disable=C1801
                self.eof = True
                if self.propagate_close:
                    self.to_stream.close()
                return None

            return self.to_stream.write(read)
        except OSError as doh:
            if doh.errno != errno.EPIPE:
                raise doh

    def is_done(self):
        """
        Returns True if the read stream is done (either it's returned EOF or
        the pump doesn't have wait_for_output set), and the write
        side does not have pending bytes to send.
        """
        return (not self.wait_for_output or self.eof) and \
                not (hasattr(self.to_stream, 'needs_write') and self.to_stream.needs_write())

    def __repr__(self):
        return "{cls}(from={from_stream}, to={to_stream})".format(
            cls=type(self).__name__,
            from_stream=self.from_stream,
            to_stream=self.to_stream)
