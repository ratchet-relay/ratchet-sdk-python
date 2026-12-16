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

RRC_ENC_DEFAULT = 0
RRC_ENC_ON = 1
RRC_ENC_OFF = 2

RRC_RETENTION_DEFAULT = 0
RRC_RETENTION_FOREVER = 0xFFFF_FFFF_FFFF_FFFF

RRC_EXTS_MAX = 8

RRC_ACL_PUBLISH = 1
RRC_ACL_CONSUME = 2
RRC_ACL_ADMIN = 4
RRC_ACL_MONITOR = 8
RRC_ACL_PRINCIPAL_MAX = 2048
RRC_ACL_TOPIC_MAX = 256
RRC_ACL_BATCH_MAX = 64
RRC_ACL_ADD = 1
RRC_ACL_REMOVE = 2
RRC_ACL_REMOVE_PRINCIPAL = 3

RRC_ALTER_RETENTION = 1
RRC_ALTER_MAX_MESSAGE = 2
RRC_ALTER_SEGMENT = 4

RRC_HEADER_NAME_MAX = 32
RRC_HEADER_VALUE_MAX = 512
RRC_HEADERS_MAX = 8

RRC_SUB_NAME_MAX = 127
RRC_BATCH_MESSAGES_MAX = 4096
RRC_START_RESUME = 0
RRC_START_EARLIEST = 1
RRC_START_LATEST = 2
RRC_CONSUMER_NODES_MAX = 16

# Health: the states of rrc_health and of a node row, and the reason bits.
RRC_HEALTH_OK = 0
RRC_HEALTH_DEGRADED = 1
RRC_HEALTH_UNHEALTHY = 2
RRC_HEALTH_UNKNOWN = 255
RRC_HEALTH_EXT_MISSING = 1
RRC_HEALTH_APPLY_STOPPED = 2
RRC_HEALTH_GROUP_NOT_OPEN = 4
RRC_HEALTH_CLUSTER_HELD_OUT = 8
RRC_HEALTH_LOG_FULL = 16
RRC_NODE_REPORT_NONE = 0xFFFF_FFFF

# Data groups. The group names RRC_GROUP_CLUSTER_NAME ("cluster") and RRC_GROUP_DEFAULT_NAME
# ("default") are strings, which the layout test cannot print: not copied.
RRC_ZONE_MAX = 64
RRC_TAGS_MAX = 8
RRC_TAG_MAX = 32

# The ranges of the cluster settings.
RRC_MAX_FRAME_BYTES_MIN = 65536
RRC_MAX_FRAME_BYTES_MAX = 8388608
RRC_MAX_INFLIGHT_APPENDS_MIN = 1
RRC_MAX_INFLIGHT_APPENDS_MAX = 1024
RRC_MIN_VOTERS_MIN = 2
RRC_MIN_VOTERS_MAX = 5
RRC_MAX_GROUPS_MIN = 1
RRC_MAX_GROUPS_MAX = 256
RRC_CONSUMER_KEEPALIVE_MIN_MS = 100
RRC_CONSUMER_KEEPALIVE_MAX_MS = 3_600_000

RRC_SEEK_SEQUENCE = 0
RRC_SEEK_EARLIEST = 1
RRC_SEEK_LATEST = 2
RRC_SEEK_TIME = 3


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
        ("max_in_flight", ctypes.c_uint32),
    )


class Rejection(ctypes.Structure):
    _fields_ = (
        ("code", ctypes.c_uint32),
        ("ext", ctypes.c_char * (RRC_EXT_NAME_MAX + 1)),
        ("text", ctypes.c_char * RRC_EXT_TEXT_MAX),
    )


class TopicOptions(ctypes.Structure):
    _fields_ = (
        ("partitions", ctypes.c_uint32),
        ("max_message_bytes", ctypes.c_uint64),
        ("segment_bytes", ctypes.c_uint64),
        ("retention_ms", ctypes.c_uint64),
        ("encryption", ctypes.c_uint8),
        ("extensions", ctypes.POINTER(ctypes.c_char_p)),
        ("extension_count", ctypes.c_size_t),
        ("force", ctypes.c_int),
        ("group", ctypes.c_char_p),
        ("create_group", ctypes.c_int),
    )


class TopicCreated(ctypes.Structure):
    _fields_ = (
        ("topic_id", ctypes.c_uint32),
        ("log_index", ctypes.c_uint64),
    )


class TopicInfo(ctypes.Structure):
    _fields_ = (
        ("name", ctypes.c_char * (RRC_TOPIC_NAME_MAX + 1)),
        ("group", ctypes.c_char * (RRC_TOPIC_NAME_MAX + 1)),
        ("topic_id", ctypes.c_uint32),
        ("partitions", ctypes.c_uint32),
        ("max_message_bytes", ctypes.c_uint32),
        ("segment_bytes", ctypes.c_uint64),
        ("retention_ms", ctypes.c_uint64),
        ("messages", ctypes.c_uint64),
        ("encrypted", ctypes.c_uint8),
        ("settings_version", ctypes.c_uint32),
        ("ext_version", ctypes.c_uint32),
        ("extension_count", ctypes.c_size_t),
        ("extensions", (ctypes.c_char * (RRC_EXT_NAME_MAX + 1)) * RRC_EXTS_MAX),
    )


class TopicDropInfo(ctypes.Structure):
    _fields_ = (
        ("topic_id", ctypes.c_uint32),
        ("partitions", ctypes.c_uint32),
        ("messages", ctypes.c_uint64),
        ("bytes", ctypes.c_uint64),
        ("acl_rules", ctypes.c_uint32),
        ("consumers", ctypes.c_uint32),
        ("cursors", ctypes.c_uint32),
        ("staged_txns", ctypes.c_uint32),
        ("prepared_txns", ctypes.c_uint32),
        ("log_index", ctypes.c_uint64),
        ("group", ctypes.c_char * 256),
        ("group_bytes", ctypes.c_uint64),
        ("not_hosted", ctypes.c_int),
    )


class TopicChange(ctypes.Structure):
    _fields_ = (
        ("mask", ctypes.c_uint32),
        ("expected_version", ctypes.c_uint32),
        ("retention_ms", ctypes.c_uint64),
        ("max_message_bytes", ctypes.c_uint32),
        ("segment_bytes", ctypes.c_uint64),
    )


class TopicAlterInfo(ctypes.Structure):
    _fields_ = (
        ("topic_id", ctypes.c_uint32),
        ("settings_version", ctypes.c_uint32),
        ("changed", ctypes.c_uint32),
        ("reductions", ctypes.c_uint32),
        ("old_retention_ms", ctypes.c_uint64),
        ("new_retention_ms", ctypes.c_uint64),
        ("old_max_message_bytes", ctypes.c_uint32),
        ("new_max_message_bytes", ctypes.c_uint32),
        ("old_segment_bytes", ctypes.c_uint64),
        ("new_segment_bytes", ctypes.c_uint64),
        ("detach_files", ctypes.c_uint32),
        ("detach_bytes", ctypes.c_uint64),
        ("detach_messages", ctypes.c_uint64),
        ("log_index", ctypes.c_uint64),
        ("not_hosted", ctypes.c_int),
    )


class TopicExtChange(ctypes.Structure):
    _fields_ = (
        ("expected_version", ctypes.c_uint32),
        ("enable", ctypes.POINTER(ctypes.c_char_p)),
        ("enable_count", ctypes.c_size_t),
        ("disable", ctypes.POINTER(ctypes.c_char_p)),
        ("disable_count", ctypes.c_size_t),
        ("force", ctypes.c_int),
    )


class TopicExtInfo(ctypes.Structure):
    _fields_ = (
        ("topic_id", ctypes.c_uint32),
        ("ext_version", ctypes.c_uint32),
        ("added", ctypes.c_uint32),
        ("removed", ctypes.c_uint32),
        ("enabled", ctypes.c_uint32),
        ("log_index", ctypes.c_uint64),
    )


class AclRule(ctypes.Structure):
    _fields_ = (
        ("principal", ctypes.c_char * (RRC_ACL_PRINCIPAL_MAX + 1)),
        ("topic", ctypes.c_char * (RRC_ACL_TOPIC_MAX + 1)),
        ("actions", ctypes.c_uint8),
    )


class AclRow(ctypes.Structure):
    _fields_ = (
        ("op", ctypes.c_uint8),
        ("rule", AclRule),
    )


class AclChanged(ctypes.Structure):
    _fields_ = (
        ("version", ctypes.c_uint64),
        ("log_index", ctypes.c_uint64),
    )


class Sample(ctypes.Structure):
    _fields_ = (
        ("found", ctypes.c_int),
        ("sequence", ctypes.c_uint64),
        ("commit_time_us", ctypes.c_uint64),
        ("payload_tag", ctypes.c_uint32),
        ("message_id", ctypes.c_uint8 * RRC_ID_BYTES),
        ("key", ctypes.POINTER(ctypes.c_uint8)),
        ("key_len", ctypes.c_size_t),
        ("value", ctypes.POINTER(ctypes.c_uint8)),
        ("value_len", ctypes.c_size_t),
        ("value_size", ctypes.c_size_t),
        ("value_omitted", ctypes.c_int),
        ("data_", ctypes.POINTER(ctypes.c_uint8)),
    )


class FoundNode(ctypes.Structure):
    _fields_ = (
        ("port", ctypes.c_uint16),
        ("host", ctypes.c_char * (RRC_NODE_HOST_MAX + 1)),
    )


class Header(ctypes.Structure):
    _fields_ = (
        ("name", ctypes.c_void_p),
        ("name_len", ctypes.c_size_t),
        ("value", ctypes.POINTER(ctypes.c_uint8)),
        ("value_len", ctypes.c_size_t),
    )


class ConsumerOptions(ctypes.Structure):
    _fields_ = (
        ("batch_max_messages", ctypes.c_uint32),
        ("batch_max_bytes", ctypes.c_uint32),
        ("start", ctypes.c_uint32),
        ("keepalive_ms", ctypes.c_uint32),
        ("nodes", ctypes.POINTER(FoundNode)),
        ("node_count", ctypes.c_size_t),
    )


class ConsumedMessage(ctypes.Structure):
    _fields_ = (
        ("sequence", ctypes.c_uint64),
        ("commit_time_us", ctypes.c_uint64),
        ("payload_tag", ctypes.c_uint32),
        ("message_id", ctypes.c_uint8 * RRC_ID_BYTES),
        ("key", ctypes.POINTER(ctypes.c_uint8)),
        ("key_len", ctypes.c_size_t),
        ("value", ctypes.POINTER(ctypes.c_uint8)),
        ("value_len", ctypes.c_size_t),
        ("header_count", ctypes.c_size_t),
        ("headers_", ctypes.POINTER(ctypes.c_uint8)),
        ("redelivered", ctypes.c_int),
        ("txn_first", ctypes.c_int),
        ("txn_last", ctypes.c_int),
        ("headers_len_", ctypes.c_uint32),
    )


class Batch(ctypes.Structure):
    _fields_ = (
        ("messages", ctypes.POINTER(ConsumedMessage)),
        ("count", ctypes.c_size_t),
        ("first_sequence", ctypes.c_uint64),
        ("last_sequence", ctypes.c_uint64),
        ("generation_", ctypes.c_uint32),
        ("epoch_", ctypes.c_uint32),
    )


class Node(ctypes.Structure):
    _fields_ = (
        ("id", ctypes.c_int32),
        ("voting", ctypes.c_int),
        ("leader", ctypes.c_int),
        ("self", ctypes.c_int),
        ("read_only", ctypes.c_int),
        ("founded", ctypes.c_int),
        ("group_not_open", ctypes.c_int),
        ("state", ctypes.c_int),
        ("reasons", ctypes.c_uint32),
        ("report_age_ms", ctypes.c_uint32),
        ("port", ctypes.c_uint16),
        ("host", ctypes.c_char * (RRC_NODE_HOST_MAX + 1)),
    )


class Group(ctypes.Structure):
    _fields_ = (
        ("name", ctypes.c_char * (RRC_TOPIC_NAME_MAX + 1)),
        ("is_cluster", ctypes.c_int),
        ("is_default", ctypes.c_int),
        ("degraded", ctypes.c_int),
        ("transferring", ctypes.c_int),
        ("hosted", ctypes.c_int),
        ("leader_id", ctypes.c_int32),
        ("leader_port", ctypes.c_uint16),
        ("leader_host", ctypes.c_char * (RRC_NODE_HOST_MAX + 1)),
        ("topic_count", ctypes.c_uint32),
        ("txlog_bytes", ctypes.c_uint64),
        ("zone", ctypes.c_char * (RRC_ZONE_MAX + 1)),
        ("tag_count", ctypes.c_size_t),
        ("tags", (ctypes.c_char * (RRC_TAG_MAX + 1)) * RRC_TAGS_MAX),
        ("member_count", ctypes.c_size_t),
        ("members", ctypes.POINTER(Node)),
    )


class ClusterSettings(ctypes.Structure):
    _fields_ = (
        ("max_frame_bytes", ctypes.c_uint64),
        ("max_inflight_appends", ctypes.c_uint64),
        ("min_voters", ctypes.c_uint64),
        ("max_groups", ctypes.c_uint64),
    )


# The C name of each struct copied here, for the layout test and the size check at load.
STRUCTS: dict[str, type[ctypes.Structure]] = {
    "rrc_options_t": Options,
    "rrc_server_info_t": ServerInfo,
    "rrc_rejection_t": Rejection,
    "rrc_topic_options_t": TopicOptions,
    "rrc_topic_created_t": TopicCreated,
    "rrc_topic_info_t": TopicInfo,
    "rrc_topic_drop_info_t": TopicDropInfo,
    "rrc_topic_change_t": TopicChange,
    "rrc_topic_alter_info_t": TopicAlterInfo,
    "rrc_topic_ext_change_t": TopicExtChange,
    "rrc_topic_ext_info_t": TopicExtInfo,
    "rrc_acl_rule_t": AclRule,
    "rrc_acl_row_t": AclRow,
    "rrc_acl_changed_t": AclChanged,
    "rrc_sample_t": Sample,
    "rrc_found_node_t": FoundNode,
    "rrc_header_t": Header,
    "rrc_consumer_options_t": ConsumerOptions,
    "rrc_message_t": ConsumedMessage,
    "rrc_batch_t": Batch,
    "rrc_node_t": Node,
    "rrc_group_t": Group,
    "rrc_cluster_settings_t": ClusterSettings,
}
