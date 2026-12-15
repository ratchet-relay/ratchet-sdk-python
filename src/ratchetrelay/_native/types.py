"""The structs and constants of rr_client.h, copied by hand.

Every struct here must match the header field for field: tests/layout compiles a C program against
rr_client.h and compares each size and offset. When librr_client reports its struct sizes
(rrc_struct_size), the loader also compares them with the library a user has installed.
"""

import ctypes

RRC_OK = 0
RRC_ERR_ARG = -1
RRC_ERR_NOMEM = -2
RRC_ERR_IO = -3
RRC_ERR_TIMEOUT = -4
RRC_ERR_TLS = -5
RRC_ERR_PROTOCOL = -6
RRC_ERR_SERVER = -7
RRC_ERR_REDIRECTS = -8
RRC_ERR_IDENTITY = -9
RRC_ERR_REJECTED = -10
RRC_ERR_ENDED = -11

RRC_SRV_NONE = 0

RRC_ID_BYTES = 16
RRC_EXT_NAME_MAX = 63
RRC_EXT_TEXT_MAX = 256
RRC_TOPIC_NAME_MAX = 255
RRC_NODE_HOST_MAX = 253

RRC_PUBLISH_OK = 0
RRC_PUBLISH_CONFLICT = 1


class Options(ctypes.Structure):
    _fields_ = (
        ("host", ctypes.c_char_p),
        ("port", ctypes.c_uint16),
        ("cert_file", ctypes.c_char_p),
        ("key_file", ctypes.c_char_p),
        ("ca_file", ctypes.c_char_p),
        ("server_id", ctypes.c_char_p),
        ("timeout_ms", ctypes.c_uint32),
        ("max_redirects", ctypes.c_uint32),
    )


class ServerInfo(ctypes.Structure):
    _fields_ = (
        ("session_id", ctypes.c_uint64),
        ("max_message_bytes", ctypes.c_uint32),
        ("max_frame_bytes", ctypes.c_uint32),
        ("txn_max_bytes", ctypes.c_uint32),
        ("txn_max_messages", ctypes.c_uint32),
        ("txn_timeout_ms", ctypes.c_uint32),
    )


class Rejection(ctypes.Structure):
    _fields_ = (
        ("code", ctypes.c_uint32),
        ("ext", ctypes.c_char * (RRC_EXT_NAME_MAX + 1)),
        ("text", ctypes.c_char * RRC_EXT_TEXT_MAX),
    )


# The C name of each struct copied here, for the layout test and the size check at load.
STRUCTS: dict[str, type[ctypes.Structure]] = {
    "rrc_options_t": Options,
    "rrc_server_info_t": ServerInfo,
    "rrc_rejection_t": Rejection,
}
