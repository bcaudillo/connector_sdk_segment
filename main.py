import grpc
from concurrent import futures
import json
import sys
import argparse
sys.path.append('sdk_pb2')

from sdk_pb2 import connector_sdk_pb2_grpc
from sdk_pb2 import common_pb2
from sdk_pb2 import connector_sdk_pb2

INFO = "INFO"
WARNING = "WARNING"
SEVERE = "SEVERE"
MAX_BATCH_RECORDS = 100
MAX_BATCH_SIZE_IN_BYTES = 100 * 1024  # 100 KiB

# Segment spec table names (singular, matching Segment's warehouse destination convention)
SEGMENT_TABLES = ["track", "identify", "page", "screen", "group"]


class ConnectorService(connector_sdk_pb2_grpc.SourceConnectorServicer):

    def ConfigurationForm(self, request, context):
        log_message(INFO, "Fetching configuration form")
        form_fields = common_pb2.ConfigurationFormResponse(
            schema_selection_supported=True,
            table_selection_supported=True
        )

        form_fields.fields.add(
            name="write_key",
            label="Segment Write Key",
            description="Your Segment source write key",
            required=True,
            text_field=common_pb2.TextField.Password,
            placeholder="your_write_key_here"
        )

        form_fields.fields.add(
            name="workspace_slug",
            label="Workspace Slug",
            description="Your Segment workspace slug",
            required=True,
            text_field=common_pb2.TextField.PlainText,
            placeholder="your_workspace_slug"
        )

        form_fields.tests.add(name="connect", label="Tests connection")

        return form_fields

    def Test(self, request, context):
        log_message(INFO, "Running connection test")
        return common_pb2.TestResponse(success=True)

    def _add_common_columns(self, table):
        """
        Stamps every Segment spec table with the common fields
        defined in https://segment.com/docs/connections/spec/common/
        """
        table.columns.add(
            name="message_id",
            type=common_pb2.DataType.STRING,
            primary_key=True
        )
        table.columns.add(name="anonymous_id",       type=common_pb2.DataType.STRING)
        table.columns.add(name="user_id",            type=common_pb2.DataType.STRING)
        table.columns.add(name="type",               type=common_pb2.DataType.STRING)
        table.columns.add(name="timestamp",          type=common_pb2.DataType.NAIVE_DATETIME)
        table.columns.add(name="received_at",        type=common_pb2.DataType.NAIVE_DATETIME)
        table.columns.add(name="sent_at",            type=common_pb2.DataType.NAIVE_DATETIME)
        table.columns.add(name="original_timestamp", type=common_pb2.DataType.NAIVE_DATETIME)
        # Blobs for variable nested objects
        table.columns.add(name="context",            type=common_pb2.DataType.JSON)
        table.columns.add(name="integrations",       type=common_pb2.DataType.JSON)

    def Schema(self, request, context):
        table_list = common_pb2.TableList()

        # --- track ---
        # Adds: event name + properties blob
        track = table_list.tables.add(name="track")
        self._add_common_columns(track)
        track.columns.add(name="event",      type=common_pb2.DataType.STRING)
        track.columns.add(name="properties", type=common_pb2.DataType.JSON)

        # --- identify ---
        # Adds: traits blob (user attributes)
        identify = table_list.tables.add(name="identify")
        self._add_common_columns(identify)
        identify.columns.add(name="traits", type=common_pb2.DataType.JSON)

        # --- page ---
        # Adds: page name + properties blob (path, url, referrer, etc.)
        page = table_list.tables.add(name="page")
        self._add_common_columns(page)
        page.columns.add(name="name",       type=common_pb2.DataType.STRING)
        page.columns.add(name="properties", type=common_pb2.DataType.JSON)

        # --- screen ---
        # Adds: screen name + properties blob (mobile equivalent of page)
        screen = table_list.tables.add(name="screen")
        self._add_common_columns(screen)
        screen.columns.add(name="name",       type=common_pb2.DataType.STRING)
        screen.columns.add(name="properties", type=common_pb2.DataType.JSON)

        # --- group ---
        # Adds: group_id + traits blob (account/company attributes)
        group = table_list.tables.add(name="group")
        self._add_common_columns(group)
        group.columns.add(name="group_id", type=common_pb2.DataType.STRING)
        group.columns.add(name="traits",   type=common_pb2.DataType.JSON)

        return connector_sdk_pb2.SchemaResponse(without_schema=table_list)

    # -------------------------------------------------------------------------
    # Helpers
    # -------------------------------------------------------------------------

    def _make_string_value(self, value: str) -> common_pb2.ValueType:
        v = common_pb2.ValueType()
        v.string = value
        return v

    def _make_datetime_value(self, value: str) -> common_pb2.ValueType:
        v = common_pb2.ValueType()
        v.naive_datetime = value
        return v

    def _make_json_value(self, value: dict) -> common_pb2.ValueType:
        v = common_pb2.ValueType()
        v.json = json.dumps(value)
        return v

    def _build_record(self, table: str, record_type: int, data: dict) -> connector_sdk_pb2.Record:
        rec = connector_sdk_pb2.Record()
        rec.type = record_type
        rec.table_name = table
        for col, val in data.items():
            rec.data[col].CopyFrom(val)
        return rec

    def _build_common_data(self, event: dict) -> dict:
        """
        Maps the common Segment fields from an incoming event payload
        to Fivetran ValueType objects, ready to pass into _build_record.
        """
        return {
            "message_id":          self._make_string_value(event.get("messageId", "")),
            "anonymous_id":        self._make_string_value(event.get("anonymousId", "")),
            "user_id":             self._make_string_value(event.get("userId", "")),
            "type":                self._make_string_value(event.get("type", "")),
            "timestamp":           self._make_string_value(event.get("timestamp", "")),
            "received_at":         self._make_string_value(event.get("receivedAt", "")),
            "sent_at":             self._make_string_value(event.get("sentAt", "")),
            "original_timestamp":  self._make_string_value(event.get("originalTimestamp", "")),
            "context":             self._make_json_value(event.get("context", {})),
            "integrations":        self._make_json_value(event.get("integrations", {})),
        }

    def _route_event(self, event: dict) -> connector_sdk_pb2.Record | None:
        """
        Routes an incoming Segment event to the correct spec table
        and builds the Fivetran record with common + type-specific fields.
        """
        event_type = event.get("type", "").lower()
        data = self._build_common_data(event)

        if event_type == "track":
            data["event"]      = self._make_string_value(event.get("event", ""))
            data["properties"] = self._make_json_value(event.get("properties", {}))
            return self._build_record("track", common_pb2.RecordType.UPSERT, data)

        elif event_type == "identify":
            data["traits"] = self._make_json_value(event.get("traits", {}))
            return self._build_record("identify", common_pb2.RecordType.UPSERT, data)

        elif event_type == "page":
            data["name"]       = self._make_string_value(event.get("name", ""))
            data["properties"] = self._make_json_value(event.get("properties", {}))
            return self._build_record("page", common_pb2.RecordType.UPSERT, data)

        elif event_type == "screen":
            data["name"]       = self._make_string_value(event.get("name", ""))
            data["properties"] = self._make_json_value(event.get("properties", {}))
            return self._build_record("screen", common_pb2.RecordType.UPSERT, data)

        elif event_type == "group":
            data["group_id"] = self._make_string_value(event.get("groupId", ""))
            data["traits"]   = self._make_json_value(event.get("traits", {}))
            return self._build_record("group", common_pb2.RecordType.UPSERT, data)

        else:
            log_message(WARNING, f"Unknown event type: {event_type}, skipping")
            return None

    # -------------------------------------------------------------------------
    # Batching
    # -------------------------------------------------------------------------

    def _records_byte_size(self, records_list):
        return connector_sdk_pb2.Records(records=records_list).ByteSize()

    def _flush_batch_if_not_empty(self, batch):
        if batch:
            yield connector_sdk_pb2.UpdateResponse(
                records=connector_sdk_pb2.Records(records=batch)
            )
            batch.clear()

    def _emit_batched_records(self, events: list, state: dict):
        """
        Accepts a list of Segment events (from a batch payload),
        routes each to the correct spec table, and emits them
        in batches respecting Fivetran's size/count caps.
        """
        batch = []

        def can_append(candidate):
            if len(batch) + 1 > MAX_BATCH_RECORDS:
                return False
            return self._records_byte_size(batch + [candidate]) <= MAX_BATCH_SIZE_IN_BYTES

        for event in events:
            record = self._route_event(event)
            if record is None:
                continue

            if can_append(record):
                batch.append(record)
            else:
                yield from self._flush_batch_if_not_empty(batch)
                if self._records_byte_size([record]) > MAX_BATCH_SIZE_IN_BYTES:
                    log_message(WARNING, "Single record exceeds 100KiB, emitting individually")
                    yield connector_sdk_pb2.UpdateResponse(record=record)
                else:
                    batch.append(record)

            # Use receivedAt as cursor — server-side timestamp, reliable for checkpointing
            state["cursor"] = event.get("receivedAt", state["cursor"])

        yield from self._flush_batch_if_not_empty(batch)

    def _emit_checkpoint(self, state: dict):
        checkpoint = connector_sdk_pb2.Checkpoint()
        checkpoint.state_json = json.dumps(state)
        yield connector_sdk_pb2.UpdateResponse(checkpoint=checkpoint)

    def _initialize_state(self, request) -> dict:
        state_json = "{}"
        if request.HasField('state_json'):
            state_json = request.state_json
        state = json.loads(state_json or "{}")
        if state.get("cursor") is None:
            state["cursor"] = None  # Will be set to first receivedAt seen
        return state

    # -------------------------------------------------------------------------
    # Update — entry point for Fivetran sync
    # -------------------------------------------------------------------------

    def Update(self, request, context):
        """
        Receives a Segment batch payload via request configuration,
        routes each event to the correct spec table, and emits records.
        """
        log_message(INFO, "Sync Start")
        state = self._initialize_state(request)

        # Segment batch payload is expected in request.configuration["batch_payload"]
        # In practice this will be the JSON body forwarded from Segment's destination
        raw_payload = request.configuration.get("batch_payload", "{}")
        payload = json.loads(raw_payload)
        events = payload.get("batch", [])

        log_message(INFO, f"Processing {len(events)} events from Segment batch")

        yield from self._emit_batched_records(events, state)
        yield from self._emit_checkpoint(state)

        log_message(INFO, "Sync Complete")


# -------------------------------------------------------------------------
# Logging + Server
# -------------------------------------------------------------------------

def log_message(level, message):
    print(f'{{"level":"{level}", "message": "{message}", "message-origin": "sdk_connector"}}')


def start_server():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=50051, help="The server port")
    args = parser.parse_args()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    connector_sdk_pb2_grpc.add_SourceConnectorServicer_to_server(ConnectorService(), server)
    server.add_insecure_port(f'[::]:{args.port}')
    server.start()
    print(f"Server started on port {args.port}...")
    server.wait_for_termination()


if __name__ == '__main__':
    print("Starting the server...")
    start_server()