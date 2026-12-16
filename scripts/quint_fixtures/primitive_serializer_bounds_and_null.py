"""Fixed-width decoding and null encoding on the public serializers."""

from quint_fixtures import actor_fixture


def check_record(_field, record):
    return {key: value["tag"] if "tag" in value else value for key, value in record.items()}


FIXTURE = actor_fixture(
    "primitive_serializer_bounds_and_null",
    project=check_record,
    fields=("lastCheck",),
    runs=(
        "shortArrayReturnsArrayUnderflowTest",
        "booleanFlagByteBoundaryTest",
        "nullEncodingBySerializerTest",
        "mutantShortArrayAsBufferUnderflowTest",
        "mutantLenientBooleanFlagTest",
        "mutantNullStringAsEmptyTest",
    ),
)
