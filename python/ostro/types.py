"""Type descriptors: how an annotation is written into the IR, and which types may feed which.

The core never reads a descriptor. The compiler checks every edge with them, and the runner will
use them to encode values, so they are plain JSON that any SDK can produce.
"""

import dataclasses
import enum
import types
import typing
from datetime import date, datetime
from decimal import Decimal

type Descriptor = dict[str, object]


class Ref[T]:
    """`Ref[T]` as an annotation: the value lives in object storage and only its reference travels.

    Not a type of its own: it only decides `inline` in the IR.
    """


class Table[T]:
    """`Table[Row]`: rows with the columns of `Row`, a `Schema` subclass or a dataclass."""


class Schema:
    """Base class of records and table rows: the annotated class attributes are the fields."""


class UnsupportedTypeError(TypeError):
    """An annotation that has no descriptor."""


# Looked up by exact class: `bool` is an `int` and `datetime` is a `date` to `issubclass`.
SCALARS: dict[object, str] = {
    int: "int",
    float: "float",
    str: "str",
    bool: "bool",
    bytes: "bytes",
    date: "date",
    datetime: "datetime",
    Decimal: "decimal",
}


def unref(annotation: object) -> tuple[object, bool]:
    """The annotation without `Ref`, and whether the value travels inline."""
    if typing.get_origin(annotation) is Ref:
        return typing.get_args(annotation)[0], False
    return annotation, True


def describe(annotation: object) -> Descriptor:
    """The descriptor of an annotation that `unref` has already stripped."""
    if annotation in SCALARS:
        return {"kind": SCALARS[annotation]}
    if isinstance(annotation, type):
        return _class(annotation)
    origin, args = typing.get_origin(annotation), typing.get_args(annotation)
    if origin is dict:
        return {"kind": "json"}
    if origin is list and len(args) == 1:
        return {"kind": "list", "item": describe(args[0])}
    rest = [arg for arg in args if arg is not types.NoneType]
    if origin in (typing.Union, types.UnionType) and len(rest) == 1 < len(args):
        return {"kind": "optional", "of": describe(rest[0])}
    if origin is Table and len(args) == 1:
        return {"kind": "table", "columns": _fields(args[0])}
    if origin is Ref:
        raise UnsupportedTypeError(
            f"`{render_annotation(annotation)}`: Ref is allowed only outermost"
        )
    raise UnsupportedTypeError(f"`{render_annotation(annotation)}` is not a supported type")


def _class(annotation: type) -> Descriptor:
    if issubclass(annotation, enum.Enum):
        return {"kind": "enum", "values": [member.value for member in annotation]}
    if annotation is dict:
        return {"kind": "json"}
    if issubclass(annotation, Schema) or dataclasses.is_dataclass(annotation):
        return {"kind": "record", "fields": _fields(annotation)}
    raise UnsupportedTypeError(f"`{render_annotation(annotation)}` is not a supported type")


def _fields(row: object) -> dict[str, object]:
    if not isinstance(row, type) or not (issubclass(row, Schema) or dataclasses.is_dataclass(row)):
        raise UnsupportedTypeError(
            f"`{render_annotation(row)}`: rows must be a Schema subclass or a dataclass"
        )
    # ponytail: a recursive record recurses forever; refuse it when records may nest themselves.
    return {name: describe(hint) for name, hint in typing.get_type_hints(row).items()}


def accepts(reader: Descriptor, writer: Descriptor) -> bool:
    """Whether a value of type `writer` may be passed where `reader` is expected.

    Structural: a reader needs only what it names, so writers may add fields and enum values may
    shrink. `int` to `float` is the one conversion.
    """
    kind, other = reader["kind"], writer["kind"]
    if kind == "optional":
        return accepts(_sub(reader, "of"), _sub(writer, "of") if other == "optional" else writer)
    if kind != other:
        return kind == "json" or (kind == "float" and other == "int")
    match kind:
        case "list":
            return accepts(_sub(reader, "item"), _sub(writer, "item"))
        case "enum":
            return all(value in _list(reader, "values") for value in _list(writer, "values"))
        case "record" | "table":
            key = "fields" if kind == "record" else "columns"
            wanted, given = _sub(reader, key), _sub(writer, key)
            return all(
                name in given and accepts(_sub(wanted, name), _sub(given, name)) for name in wanted
            )
    return True


def render(descriptor: Descriptor) -> str:
    """A descriptor in the words of an error message."""
    kind = descriptor["kind"]
    match kind:
        case "list":
            return f"list[{render(_sub(descriptor, 'item'))}]"
        case "optional":
            return f"{render(_sub(descriptor, 'of'))} | None"
        case "enum":
            return "one of " + ", ".join(repr(value) for value in _list(descriptor, "values"))
        case "record" | "table":
            columns = _sub(descriptor, "fields" if kind == "record" else "columns")
            inside = ", ".join(f"{name}: {render(_sub(columns, name))}" for name in columns)
            return f"{kind}({inside})"
    return str(kind)


def render_annotation(annotation: object) -> str:
    if isinstance(annotation, type) and not typing.get_args(annotation):
        return annotation.__qualname__
    return repr(annotation).replace("ostro.types.", "")


def _sub(descriptor: dict[str, object], key: str) -> Descriptor:
    value = descriptor[key]
    assert isinstance(value, dict)
    return value


def _list(descriptor: Descriptor, key: str) -> list[object]:
    value = descriptor[key]
    assert isinstance(value, list)
    return value
