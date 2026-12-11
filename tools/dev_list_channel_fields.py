'''List every channel meta field the Python side writes.

A developer tool, not run by the tests. It statically scans the
channel queue module and its callers and writes two files consumed by
the ``every_python_field_is_mapped`` Rust test:

* ``fields_mapped.txt`` - names a record field or a blob field;
* ``fields_derived.txt`` - names from ``RESERVED_FIELDS`` and
  ``DERIVED_FIELDS`` of ``record.rs``.

Sources of field names:

* ``set_meta`` and ``mark`` calls in ``scrape_exchange/`` and
  ``tools/``;
* ``hset``/``hsetnx``/``hincrby`` calls on the channel meta hash in
  ``channel_scrape_queue.py``;
* the field arguments of the Lua scripts in that module.

The scan is textual, so it cannot resolve a dict built at run time
(``**fields``); such names are listed in ``RUNTIME_FIELDS``. A
name it finds that is not a channel meta field is listed in
``SKIP_FIELDS`` with a comment.
'''

import ast
import re
import sys
from collections.abc import Iterator
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from scrape_exchange.env_files import ENV_FILES

REPO_ROOT: Path = Path(__file__).resolve().parent.parent
QUEUE_MODULE: Path = REPO_ROOT / 'scrape_exchange/channel_scrape_queue.py'
SOURCE_DIRS: tuple[str, ...] = ('scrape_exchange', 'tools')
RECORD_RS: Path = (
    REPO_ROOT / 'backlog-server/channel-server/src/record.rs'
)

# Names the static scan finds that are not channel meta fields.
SKIP_FIELDS: frozenset[str] = frozenset({
    # Written only to h: handle meta, which the design keeps in Redis;
    # an i: channel record has no such field (record.rs, top comment).
    'resolve_attempts',
})

# Names written only through dicts built at run time and passed as
# ``set_meta(member, **fields)``, which the scan cannot resolve.
RUNTIME_FIELDS: frozenset[str] = frozenset({
    # tools/yt_channel_scrape.py:_count_meta and
    # scrape_exchange/youtube/low_subs_recheck.py:_count_fields.
    'subscriber_count',
    'topic',
    'view_count',
})

LUA_CALL_RE: re.Pattern[str] = re.compile(
    r"redis\.call\(\s*'(HSETNX|HSET|HINCRBY)'",
)
LUA_IDENT_RE: re.Pattern[str] = re.compile(
    r"^'([A-Za-z_][A-Za-z0-9_]*)'$",
)
HASH_CALLS: frozenset[str] = frozenset({'hset', 'hsetnx', 'hincrby'})


class FieldsSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix='YT_CHANNEL_FIELDS_', env_file=ENV_FILES,
        extra='ignore', cli_parse_args=True, cli_kebab_case=True,
    )

    output_dir: Path = Field(
        default=REPO_ROOT / 'backlog-server/channel-server/tests',
        description=(
            'Directory for fields_mapped.txt and fields_derived.txt.'
        ),
    )


def _rust_array(text: str, name: str) -> set[str]:
    match: re.Match[str] | None = re.search(
        rf'pub const {name}: &\[&str\] = &\[(.*?)\];',
        text,
        re.DOTALL,
    )
    if match is None:
        raise SystemExit(f'cannot find {name} in {RECORD_RS}')
    return set(re.findall(r'"([^"]+)"', match.group(1)))


def _parse_module(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding='utf-8'), filename=str(path))


def _literal_str(node: ast.AST | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _call_attr(func: ast.expr) -> str | None:
    if isinstance(func, ast.Attribute):
        return func.attr
    if isinstance(func, ast.Name):
        return func.id
    return None


def _stored_constants(tree: ast.Module) -> dict[str, str]:
    '''Module-level ``NAME = 'value'`` string constants.'''
    constants: dict[str, str] = {}
    node: ast.stmt
    for node in tree.body:
        targets: list[ast.expr]
        value: ast.expr | None
        if isinstance(node, ast.Assign):
            targets = list(node.targets)
            value = node.value
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
            value = node.value
        else:
            continue
        text: str | None = _literal_str(value)
        if text is None:
            continue
        target: ast.expr
        for target in targets:
            if isinstance(target, ast.Name):
                constants[target.id] = text
    return constants


def _lua_scripts(tree: ast.Module) -> Iterator[str]:
    node: ast.stmt
    for node in tree.body:
        targets: list[ast.expr]
        value: ast.expr | None
        if isinstance(node, ast.Assign):
            targets = list(node.targets)
            value = node.value
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
            value = node.value
        else:
            continue
        text: str | None = _literal_str(value)
        if text is None:
            continue
        target: ast.expr
        for target in targets:
            if isinstance(target, ast.Name) and target.id.endswith(
                '_LUA',
            ):
                yield text


def _balanced_end(text: str, start: int) -> int | None:
    '''Index of the ``)`` matching the ``(`` at *start*.'''
    depth: int = 0
    quote: str | None = None
    index: int = start
    while index < len(text):
        char: str = text[index]
        if quote is not None:
            if char == '\\':
                index += 2
                continue
            if char == quote:
                quote = None
        elif char in ('"', "'"):
            quote = char
        elif char == '(':
            depth += 1
        elif char == ')':
            depth -= 1
            if depth == 0:
                return index
        index += 1
    return None


def _split_args(text: str) -> list[str]:
    '''Split a Lua argument list on top-level commas.'''
    args: list[str] = []
    current: list[str] = []
    depth: int = 0
    quote: str | None = None
    index: int = 0
    while index < len(text):
        char: str = text[index]
        if quote is not None:
            current.append(char)
            if char == '\\' and index + 1 < len(text):
                index += 1
                current.append(text[index])
            elif char == quote:
                quote = None
        elif char in ('"', "'"):
            quote = char
            current.append(char)
        elif char in '([':
            depth += 1
            current.append(char)
        elif char in ')]':
            depth -= 1
            current.append(char)
        elif char == ',' and depth == 0:
            args.append(''.join(current).strip())
            current = []
        else:
            current.append(char)
        index += 1
    if current:
        args.append(''.join(current).strip())
    return args


def _lua_field(argument: str) -> str | None:
    match: re.Match[str] | None = LUA_IDENT_RE.match(argument.strip())
    return match.group(1) if match else None


def _lua_fields(tree: ast.Module) -> set[str]:
    fields: set[str] = set()
    script: str
    for script in _lua_scripts(tree):
        match: re.Match[str]
        for match in LUA_CALL_RE.finditer(script):
            open_index: int = script.index('(', match.start())
            end: int | None = _balanced_end(script, open_index)
            if end is None:
                continue
            args: list[str] = _split_args(
                script[open_index + 1:end],
            )
            if match.group(1) == 'HINCRBY':
                if len(args) >= 3:
                    field: str | None = _lua_field(args[2])
                    if field is not None:
                        fields.add(field)
                continue
            index: int = 2
            while index < len(args):
                field = _lua_field(args[index])
                if field is not None:
                    fields.add(field)
                index += 2
    return fields


def _is_meta_key(expr: ast.expr, names: set[str]) -> bool:
    if isinstance(expr, ast.Name) and expr.id in names:
        return True
    if isinstance(expr, ast.Call):
        return _call_attr(expr.func) == '_k_meta'
    return False


def _meta_variables(func: ast.AST) -> set[str]:
    '''Names inside *func* assigned from ``self._k_meta(...)``.'''
    names: set[str] = set()
    node: ast.AST
    for node in ast.walk(func):
        value: ast.expr | None = None
        targets: list[ast.expr] = []
        if isinstance(node, ast.Assign):
            value = node.value
            targets = list(node.targets)
        elif isinstance(node, ast.AnnAssign):
            value = node.value
            targets = [node.target]
        if not isinstance(value, ast.Call):
            continue
        if _call_attr(value.func) != '_k_meta':
            continue
        target: ast.expr
        for target in targets:
            if isinstance(target, ast.Name):
                names.add(target.id)
    return names


def _hash_write_fields(tree: ast.Module) -> set[str]:
    '''Field names written by hset/hsetnx/hincrby on a meta hash.'''
    fields: set[str] = set()
    func: ast.AST
    for func in ast.walk(tree):
        if not isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        names: set[str] = _meta_variables(func)
        node: ast.AST
        for node in ast.walk(func):
            if not isinstance(node, ast.Call):
                continue
            command: str | None = _call_attr(node.func)
            if command not in HASH_CALLS:
                continue
            if not node.args or not _is_meta_key(node.args[0], names):
                continue
            if len(node.args) > 1:
                field: str | None = _literal_str(node.args[1])
                if field is not None:
                    fields.add(field)
            keyword: ast.keyword
            for keyword in node.keywords:
                if keyword.arg != 'mapping':
                    continue
                if not isinstance(keyword.value, ast.Dict):
                    continue
                key: ast.expr | None
                for key in keyword.value.keys:
                    field = _literal_str(key)
                    if field is not None:
                        fields.add(field)
    return fields


def _mark_record_fields(tree: ast.Module) -> set[str]:
    '''Keys the ``mark`` method puts in its state-hash record.'''
    fields: set[str] = set()
    node: ast.AST
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.name != 'mark':
            continue
        statement: ast.AST
        for statement in ast.walk(node):
            value: ast.expr | None = None
            target: ast.expr | None = None
            if isinstance(statement, ast.Assign):
                if len(statement.targets) != 1:
                    continue
                target = statement.targets[0]
                value = statement.value
            elif isinstance(statement, ast.AnnAssign):
                target = statement.target
                value = statement.value
            if not isinstance(target, ast.Name):
                continue
            if target.id != 'record':
                continue
            if not isinstance(value, ast.Dict):
                continue
            key: ast.expr | None
            for key in value.keys:
                field: str | None = _literal_str(key)
                if field is not None:
                    fields.add(field)
    return fields


def _set_meta_fields(
    tree: ast.Module, constants: dict[str, str],
) -> set[str]:
    fields: set[str] = set()
    node: ast.AST
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if _call_attr(node.func) != 'set_meta':
            continue
        keyword: ast.keyword
        for keyword in node.keywords:
            if keyword.arg is not None:
                fields.add(keyword.arg)
                continue
            if not isinstance(keyword.value, ast.Dict):
                continue
            key: ast.expr | None
            for key in keyword.value.keys:
                literal: str | None = _literal_str(key)
                if literal is not None:
                    fields.add(literal)
                elif isinstance(key, ast.Name):
                    resolved: str | None = constants.get(key.id)
                    if resolved is not None:
                        fields.add(resolved)
    return fields


def _mark_extra_fields(tree: ast.Module) -> set[str]:
    fields: set[str] = set()
    node: ast.AST
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if _call_attr(node.func) != 'mark':
            continue
        keyword: ast.keyword
        for keyword in node.keywords:
            if keyword.arg != 'extra':
                continue
            if not isinstance(keyword.value, ast.Dict):
                continue
            key: ast.expr | None
            for key in keyword.value.keys:
                field: str | None = _literal_str(key)
                if field is not None:
                    fields.add(field)
    return fields


def collect() -> tuple[list[str], list[str]]:
    '''The mapped and derived field names, sorted and unique.'''
    queue_tree: ast.Module = _parse_module(QUEUE_MODULE)
    constants: dict[str, str] = _stored_constants(queue_tree)
    fields: set[str] = _lua_fields(queue_tree)
    fields |= _hash_write_fields(queue_tree)
    fields |= _mark_record_fields(queue_tree)
    path: Path
    for directory in SOURCE_DIRS:
        for path in sorted((REPO_ROOT / directory).rglob('*.py')):
            tree: ast.Module = _parse_module(path)
            module_constants: dict[str, str] = (
                _stored_constants(tree)
            )
            fields |= _set_meta_fields(
                tree, {**constants, **module_constants},
            )
            fields |= _mark_extra_fields(tree)
    fields |= RUNTIME_FIELDS
    fields -= SKIP_FIELDS

    record_text: str = RECORD_RS.read_text(encoding='utf-8')
    special: set[str] = _rust_array(
        record_text, 'RESERVED_FIELDS',
    ) | _rust_array(record_text, 'DERIVED_FIELDS')
    mapped: list[str] = sorted(
        field for field in fields if field not in special
    )
    return mapped, sorted(special)


def main() -> int:
    settings: FieldsSettings = FieldsSettings()
    mapped: list[str]
    derived: list[str]
    mapped, derived = collect()
    settings.output_dir.mkdir(parents=True, exist_ok=True)
    (settings.output_dir / 'fields_mapped.txt').write_text(
        '\n'.join(mapped) + '\n', encoding='utf-8',
    )
    (settings.output_dir / 'fields_derived.txt').write_text(
        '\n'.join(derived) + '\n', encoding='utf-8',
    )
    print(
        f'wrote {len(mapped)} mapped and {len(derived)} derived '
        f'fields to {settings.output_dir}',
    )
    return 0


if __name__ == '__main__':
    sys.exit(main())
