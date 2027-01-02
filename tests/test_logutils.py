import io
import logging

from rq.logutils import ColorizingStreamHandler


class _TTYStream(io.StringIO):
    def isatty(self):
        return True


def _format(message, log_format='%(message)s'):
    handler = ColorizingStreamHandler(stream=_TTYStream())
    handler.setFormatter(logging.Formatter(log_format))
    record = logging.LogRecord('rq.worker', logging.INFO, __file__, 1, message, (), None)
    return handler.format(record)


def test_format_single_word_message_on_tty():
    # A custom log format without a timestamp can produce a first line
    # with no space in it; formatting it must not raise.
    assert _format('hello') == 'hello'


def test_format_empty_message_on_tty():
    assert _format('') == ''


def test_format_message_with_spaces_on_tty():
    assert _format('hello world') == 'hello world'
    assert _format('12:00:00 hello world', log_format='%(message)s') == '12:00:00 hello world'
