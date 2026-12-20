"""Type descriptors: how an annotation is written into the IR, and which types may feed which.

The core never reads a descriptor. The compiler checks every edge with them, and the runner will
use them to encode values, so they are plain JSON that any SDK can produce.
"""

import dataclasses
import enum
import json
import types
import typing
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import date, datetime
from decimal import Decimal

type Descriptor = dict[str, object]


# `Ref[T]` as an annotation: the value lives in object storage and only its reference travels.
# Not a type of its own: to a type checker it is `T`, and to the compiler and the runner it only
# decides `inline` in the IR.
type Ref[T] = T


class Table[T](typing.Protocol):
    """`Table[Row]`: rows with the columns of `Row`, a `Schema` subclass or a dataclass.

    A task returns any iterable of rows for one. A task given one gets an iterator, read from
    storage as it is consumed: it can be read once.
    """

    def __iter__(self) -> Iterator[T]: ...


@typing.dataclass_transform()
class Schema:
    """Base class of records and table rows: the annotated class attributes are the fields.

    Subclasses are dataclasses, so a record can be written as a constant: `Row(order_id=1)`.
    """

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        dataclasses.dataclass(cls)
        # The generated __init__ is kept aside, not on the class: a `@dataclass(frozen=True)` above
        # the class then writes its own, as it would not replace one that is there.
        _INITS[cls] = vars(cls)["__init__"]
        type.__delattr__(cls, "__init__")

    def __init__(self, *args: object, **kwargs: object) -> None:
        _INITS[type(self)](self, *args, **kwargs)


_INITS: dict[type, Callable[..., None]] = {}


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
SCALAR_TYPES = {kind: scalar for scalar, kind in SCALARS.items()}
# Values of these types inside a mapping are plain JSON, with nothing to decode them by.
PLAIN_JSON = (object, typing.Any)


def unref(annotation: object) -> tuple[object, bool]:
    """The annotation without `Ref`, and whether the value travels inline."""
    if typing.get_origin(annotation) is Ref:
        # A type alias takes any number of arguments at run time; only a type checker counts them.
        if len(typing.get_args(annotation)) != 1:
            raise UnsupportedTypeError(
                f"`{render_annotation(annotation)}`: Ref takes exactly one type"
            )
        return typing.get_args(annotation)[0], False
    return annotation, True


def describe(annotation: object, inside: tuple[type, ...] = ()) -> Descriptor:
    """The descriptor of an annotation that `unref` has already stripped. `inside` holds the
    records being described, to refuse one that contains itself."""
    if annotation in SCALARS:
        return {"kind": SCALARS[annotation]}
    if isinstance(annotation, type):
        return _class(annotation, inside)
    origin, args = typing.get_origin(annotation), typing.get_args(annotation)
    if origin is dict:
        if args and args[0] is not str:
            raise UnsupportedTypeError(
                f"`{render_annotation(annotation)}`: JSON keys are strings, "
                "so a mapping's keys must be `str`"
            )
        if len(args) == 2 and args[1] not in PLAIN_JSON:  # noqa: PLR2004 - key and value
            describe(args[1], inside)  # the runner decodes each value by it
        return {"kind": "json"}
    if origin is list and len(args) == 1:
        return {"kind": "list", "item": describe(args[0], inside)}
    rest = [arg for arg in args if arg is not types.NoneType]
    if origin in (typing.Union, types.UnionType) and len(rest) == 1 < len(args):
        return {"kind": "optional", "of": describe(rest[0], inside)}
    if origin is Table and len(args) == 1:
        return {"kind": "table", "columns": _fields(args[0], inside)}
    if origin is Ref:
        raise UnsupportedTypeError(
            f"`{render_annotation(annotation)}`: Ref is allowed only outermost"
        )
    raise UnsupportedTypeError(f"`{render_annotation(annotation)}` is not a supported type")


def _class(annotation: type, inside: tuple[type, ...]) -> Descriptor:
    if issubclass(annotation, enum.Enum):
        values = [member.value for member in annotation]
        for value in values:
            if not _has_json_form(value):
                raise UnsupportedTypeError(
                    f"`{render_annotation(annotation)}`: the enum value {value!r} has no JSON form"
                )
        return {"kind": "enum", "values": values}
    if annotation is dict:
        return {"kind": "json"}
    if issubclass(annotation, Schema) or dataclasses.is_dataclass(annotation):
        return {"kind": "record", "fields": _fields(annotation, inside)}
    raise UnsupportedTypeError(f"`{render_annotation(annotation)}` is not a supported type")


def _has_json_form(value: object) -> bool:
    """Whether JSON gives back this value, of this type: not a set, an object, `nan`, `inf` or a
    tuple."""
    try:
        return same_member(json.loads(json.dumps(value, allow_nan=False)), [value])
    except (TypeError, ValueError):
        return False


def same_member(value: object, values: Iterable[object]) -> bool:
    """Whether `value` is one of `values` by value and by type, as the runner's reader decides it:
    `True` is not 1 and 1 is not 1.0, though Python's `==` and `in` say they are."""
    return any(type(value) is type(other) and value == other for other in values)


def _fields(row: object, inside: tuple[type, ...]) -> dict[str, object]:
    if not isinstance(row, type) or not (issubclass(row, Schema) or dataclasses.is_dataclass(row)):
        raise UnsupportedTypeError(
            f"`{render_annotation(row)}`: rows must be a Schema subclass or a dataclass"
        )
    if row in inside:
        raise UnsupportedTypeError(f"record `{row.__qualname__}` contains itself")
    try:
        hints = typing.get_type_hints(row)
    except (NameError, TypeError) as error:
        raise UnsupportedTypeError(
            f"the fields of `{row.__qualname__}` cannot be read: {error}"
        ) from error
    return {name: describe(hint, (*inside, row)) for name, hint in hints.items()}


def accepts(reader: Descriptor, writer: Descriptor) -> bool:
    """Whether a value of type `writer` may be passed where `reader` is expected."""
    return mismatch(reader, writer) is None


def mismatch(reader: Descriptor, writer: Descriptor) -> str | None:
    """Why a value of type `writer` may not be passed where `reader` is expected, or None.

    Structural: a reader needs only what it names, so writers may add fields and enum values may
    shrink. `int` to `float` is the one conversion. The answer names the first field that differs.
    """
    kind, other = reader["kind"], writer["kind"]
    if kind == "optional":
        return mismatch(_sub(reader, "of"), _sub(writer, "of") if other == "optional" else writer)
    if kind == other:
        return _mismatch_inside(reader, writer)
    if kind == "json" or (kind == "float" and other == "int"):
        return None
    return f"expected {render(reader)}, got {render(writer)}"


def _mismatch_inside(reader: Descriptor, writer: Descriptor) -> str | None:
    match reader["kind"]:
        case "list":
            inner = mismatch(_sub(reader, "item"), _sub(writer, "item"))
            return None if inner is None else f"list item: {inner}"
        case "enum":
            wanted = _list(reader, "values")
            extra = [v for v in _list(writer, "values") if not same_member(v, wanted)]
            return f"value {extra[0]!r} is not one of the expected values" if extra else None
        case "record" | "table":
            return _mismatch_fields(reader, writer)
    return None


def _mismatch_fields(reader: Descriptor, writer: Descriptor) -> str | None:
    noun, key = ("field", "fields") if reader["kind"] == "record" else ("column", "columns")
    wanted, given = _sub(reader, key), _sub(writer, key)
    for name in wanted:
        if name not in given:
            return f"{noun} `{name}` is missing"
        inner = mismatch(_sub(wanted, name), _sub(given, name))
        if inner is not None:
            return f"{noun} `{name}`: {inner}"
    return None


def fits(descriptor: Descriptor, value: object) -> str | None:
    """Why a Python value may not be passed as a constant of this type, or None."""
    kind = descriptor["kind"]
    if kind == "json" or (kind == "optional" and value is None):
        return None
    if kind == "optional":
        return fits(_sub(descriptor, "of"), value)
    if kind in ("list", "enum", "record", "table"):
        return _fits_composite(descriptor, value)
    expected = SCALAR_TYPES.get(str(kind))
    if isinstance(value, enum.Enum) and isinstance(value, str | int):
        value = value.value  # a StrEnum or IntEnum member is written as its value
    if type(value) is expected or (kind == "float" and type(value) is int):
        return None
    return f"expected {render(descriptor)}, got {type(value).__name__}"


def _fits_composite(descriptor: Descriptor, value: object) -> str | None:
    kind = descriptor["kind"]
    if kind == "table":
        return "a table cannot be a constant"
    if kind == "enum":
        plain = value.value if isinstance(value, enum.Enum) else value
        return (
            None
            if same_member(plain, _list(descriptor, "values"))
            else f"{value!r} is not a member"
        )
    if kind == "list" and isinstance(value, list | tuple):
        item = _sub(descriptor, "item")
        wrong = ((index, fits(item, element)) for index, element in enumerate(value))
        return next((f"item {index}: {why}" for index, why in wrong if why is not None), None)
    if kind == "record" and (dataclasses.is_dataclass(value) or isinstance(value, Mapping)):
        return _fits_fields(_sub(descriptor, "fields"), value)
    return f"expected {render(descriptor)}, got {type(value).__name__}"


def _fits_fields(fields: Descriptor, value: object) -> str | None:
    for name in fields:
        if isinstance(value, Mapping):
            if name not in value:
                if _sub(fields, name)["kind"] == "optional":
                    continue  # the reader gets None
                return f"field `{name}` is missing"
            item = value[name]
        else:
            item = getattr(value, name, _MISSING)
            if item is _MISSING:
                return f"field `{name}` is missing"
        if (inner := fits(_sub(fields, name), item)) is not None:
            return f"field `{name}`: {inner}"
    return None


_MISSING = object()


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
