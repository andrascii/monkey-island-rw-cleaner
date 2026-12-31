#!/usr/bin/env python3
"""
Extracts a Doxygen-style symbol, class hierarchy, module dependency,
endpoint/handler, protobuf, and env-var index from a Python Monkey Island
service repository into `data/codebase.js` (`window.MI_CODEBASE`), usable
directly over `file://`.
"""

import ast
import json
import re
import subprocess
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

GUIDE_DIR = Path(__file__).resolve().parent
DEFAULT_REPO = GUIDE_DIR.parent.parent

SKIP_DIRS = {
    '.git', '.venv', 'venv', '__pycache__', '.pytest_cache', '.ruff_cache',
    '.mypy_cache', '.claude', '.vscode', '.idea', '.playwright-mcp', '.firecrawl',
    '.impeccable', 'node_modules', 'dist', 'build', 'staticfiles', 'htmlcov',
    'migrations', 'alembic', 'log', 'logs', 'docs', 'assets', 'images',
    'email_assets', 'failed-webhooks', 'charge-tasks', 'awaiting-webhook',
}

ENDPOINT_DECORATOR_HINTS = (
    'router.', 'dp.', 'app.get', 'app.post', 'app.put', 'app.delete', 'app.patch',
    'app.route', 'app.api_route', 'app.websocket', 'app.on_event', 'app.middleware',
    'require_', 'csrf_exempt', 'login_required', 'staff_member_required',
    'api_view', 'shared_task', 'celery', 'on_startup', 'on_shutdown',
)

MODEL_BASES = {
    'Base', 'Model', 'models.Model', 'BaseModel', 'SQLModel', 'TypedDict',
    'NamedTuple', 'StatesGroup', 'Enum', 'IntEnum', 'StrEnum',
}

NOTABLE_EXTERNAL_BASES = {
    'Base', 'Model', 'models.Model', 'BaseModel', 'BaseMiddleware', 'BaseFilter',
    'StatesGroup', 'BaseCommand', 'Exception', 'RuntimeError', 'ValueError',
    'Enum', 'IntEnum', 'StrEnum', 'Protocol', 'ABC',
}

SKIP_JS_PARTS = {'vendor', 'lib', 'min', 'node_modules', 'chart.umd', 'htmx'}

PAYMENT_PREFIX_GROUPS = (
    ('cashera_', 'cashera'),
    ('cp_', 'cloudpayments'),
    ('paw_', 'paw'),
    ('yk_', 'yookassa'),
    ('wata_', 'wata'),
    ('stars_', 'stars'),
    ('rwms_', 'rwms'),
)


def git_info(repo: Path) -> dict:
    def run(args: list[str]) -> str:
        try:
            return subprocess.check_output(
                ['git', '-C', str(repo), *args],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
        except Exception:
            return ''

    return {
        'repo_name': repo.name,
        'version': run(['describe', '--tags', '--abbrev=0']) or run(['rev-parse', '--short', 'HEAD']) or 'main',
        'commit': run(['rev-parse', '--short', 'HEAD']),
        'commit_date': run(['log', '-1', '--format=%cs']),
        'branch': run(['rev-parse', '--abbrev-ref', 'HEAD']) or 'main',
        'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M'),
    }


def is_skipped_path(rel_parts: tuple[str, ...]) -> bool:
    for part in rel_parts[:-1]:
        if part in SKIP_DIRS or part.startswith('.'):
            return True
    return False


def is_test_file(rel: str) -> bool:
    parts = Path(rel).parts
    name = Path(rel).name
    if any(p in ('tests', 'test', 'tests_js') for p in parts):
        return True
    if name in ('tests.py', 'conftest.py', 'cash_test_helpers.py'):
        return True
    return (
        name.startswith('test_')
        or name.startswith('tests_')
        or name.endswith('_test.py')
        or name.endswith('_tests.py')
    )


def make_module_resolver(own_py: list[Path], repo: Path):
    root_py = [p for p in own_py if len(p.relative_to(repo).parts) == 1]
    flat_root = len(root_py) >= 3
    group_by_prefix = len(root_py) > 20

    def get_module(rel_parts: tuple[str, ...]) -> str:
        if len(rel_parts) == 1:
            stem = Path(rel_parts[0]).stem
            if stem.endswith('_pb2') or stem.endswith('_pb2_grpc'):
                return 'proto'
            if not flat_root:
                return 'root'
            if group_by_prefix:
                for pref, grp in PAYMENT_PREFIX_GROUPS:
                    if stem.startswith(pref):
                        return grp
                if stem in ('main', 'config', 'payment_handlers', 'refund_handlers'):
                    return stem
                return 'core'
            return stem
        if rel_parts[0] == 'common':
            return f"common/{rel_parts[1]}" if len(rel_parts) >= 3 else 'common'
        if rel_parts[0] == 'engine':
            if len(rel_parts) >= 3:
                return f"engine/{rel_parts[1]}"
            stem = Path(rel_parts[1]).stem
            if stem.startswith('admin'):
                return 'engine/admin'
            if 'view' in stem or stem in ('urls', 'cabinet', 'landing'):
                return 'engine/views'
            return 'engine/core'
        return rel_parts[0]

    return get_module


def safe_unparse(node: ast.AST | None) -> str:
    if node is None:
        return ''
    try:
        text = ast.unparse(node)
    except Exception:
        return ''
    return re.sub(r'\s+', ' ', text).strip()


def clean_doc(node: ast.AST) -> str:
    doc = ast.get_docstring(node) or ''
    return re.sub(r'\s+', ' ', doc).strip()[:420]


def format_args(args: ast.arguments) -> str:
    parts: list[str] = []
    pos_all = list(args.posonlyargs) + list(args.args)
    defaults_offset = len(pos_all) - len(args.defaults)
    for idx, arg in enumerate(pos_all):
        if idx == 0 and arg.arg in ('self', 'cls'):
            continue
        s = arg.arg
        if arg.annotation:
            s += f': {safe_unparse(arg.annotation)}'
        d_idx = idx - defaults_offset
        if 0 <= d_idx < len(args.defaults):
            dval = safe_unparse(args.defaults[d_idx])
            if len(dval) > 28:
                dval = dval[:25] + '...'
            s += f'={dval}'
        parts.append(s)
    if args.vararg:
        parts.append('*' + args.vararg.arg)
    for kw, kd in zip(args.kwonlyargs, args.kw_defaults):
        s = kw.arg
        if kw.annotation:
            s += f': {safe_unparse(kw.annotation)}'
        if kd is not None:
            dval = safe_unparse(kd)
            if len(dval) > 28:
                dval = dval[:25] + '...'
            s += f'={dval}'
        parts.append(s)
    if args.kwarg:
        parts.append('**' + args.kwarg.arg)
    sig = '(' + ', '.join(parts) + ')'
    if len(sig) > 120:
        sig = sig[:117] + '...)'
    return sig


def extract_route_from_decorators(decs: list[str]) -> str | None:
    for d in decs:
        m = re.search(
            r'\b(get|post|put|delete|patch|route|api_route|websocket|message|callback_query|pre_checkout_query)\s*\(([^)]*)\)',
            d,
        )
        if m:
            verb = m.group(1).upper()
            arg = m.group(2).strip()
            if len(arg) > 70:
                arg = arg[:67] + '...'
            return f"{verb} {arg}" if arg else verb
    return None


def is_sensitive_env_name(name: str) -> bool:
    return any(s in name for s in ('SECRET', 'TOKEN', 'KEY', 'PASS', 'PWD', 'DSN', 'AUTH', 'CRED'))


def extract_env_vars_from_tree(tree: ast.AST, rel: str) -> list[dict]:
    found: list[dict] = []
    seen: set[str] = set()
    is_config_file = Path(rel).name in ('config.py', 'settings.py', 'env.py')

    # Pattern 1: Monkey Island convention in config.py: VAR_NAME = "VAR_NAME"
    if is_config_file and isinstance(tree, ast.Module):
        for node in tree.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                tname = node.targets[0].id
                if (
                    isinstance(node.value, ast.Constant)
                    and isinstance(node.value.value, str)
                    and node.value.value == tname
                    and re.match(r'^[A-Z][A-Z0-9_]{2,}$', tname)
                    and tname not in seen
                ):
                    seen.add(tname)
                    found.append({'name': tname, 'default': '', 'file': rel, 'line': node.lineno})

    # Pattern 2: os.getenv / os.environ.get / os.environ[...] / env(...)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            fn = safe_unparse(node.func)
            if fn in ('os.getenv', 'os.environ.get', 'getenv', 'env', 'env.str', 'env.int', 'env.bool') or fn.endswith(
                ('_env', '_env_var', '_str_env', '_int_env', '_bool_env', '_float_env')
            ):
                if node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                    name = node.args[0].value
                    if re.match(r'^[A-Z][A-Z0-9_]{2,}$', name) and name not in seen:
                        seen.add(name)
                        default = ''
                        if len(node.args) >= 2 and isinstance(node.args[1], ast.Constant) and not is_sensitive_env_name(name):
                            default = repr(node.args[1].value)[:40]
                        found.append({'name': name, 'default': default, 'file': rel, 'line': getattr(node, 'lineno', 1)})
        elif isinstance(node, ast.Subscript):
            val = safe_unparse(node.value)
            if val == 'os.environ' and isinstance(node.slice, ast.Constant) and isinstance(node.slice.value, str):
                name = node.slice.value
                if re.match(r'^[A-Z][A-Z0-9_]{2,}$', name) and name not in seen:
                    seen.add(name)
                    found.append({'name': name, 'default': '(required)', 'file': rel, 'line': getattr(node, 'lineno', 1)})
    return found


def extract_django_urls(tree: ast.AST, rel: str, mod: str) -> list[dict]:
    routes: list[dict] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            fn = safe_unparse(node.func)
            if fn in ('path', 're_path', 'url') and len(node.args) >= 2:
                if isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                    pattern = node.args[0].value
                    target = safe_unparse(node.args[1])
                    if 'include(' in target:
                        continue
                    rname = ''
                    for kw in node.keywords:
                        if kw.arg == 'name' and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                            rname = kw.value.value
                    routes.append({
                        'name': rname or target.split('.')[-1],
                        'kind': 'Django URL',
                        'category': 'endpoint',
                        'categories': ['endpoint'],
                        'badge_class': 'k-sealed',
                        'file': rel,
                        'line': getattr(node, 'lineno', 1),
                        'module': mod,
                        'route': f"/{pattern.lstrip('/')}",
                        'sig': target[:90],
                        'doc': f"URL маршрут Django → {target}",
                        'members': [],
                    })
    return routes


def extract_proto_files(repo: Path) -> tuple[list[dict], list[dict]]:
    symbols: list[dict] = []
    hierarchies: list[dict] = []
    for p in sorted(repo.rglob('*.proto')):
        rel_parts = p.relative_to(repo).parts
        if is_skipped_path(rel_parts) or rel_parts[0] == 'common':
            continue
        rel = str(p.relative_to(repo))
        text = p.read_text(encoding='utf-8', errors='replace')
        lines = text.splitlines()
        cur_svc = None
        svc_rpcs: dict[str, list[dict]] = defaultdict(list)
        svc_line: dict[str, int] = {}
        for idx, line in enumerate(lines, 1):
            ms = re.match(r'^\s*service\s+([A-Za-z_]\w*)\s*\{', line)
            if ms:
                cur_svc = ms.group(1)
                svc_line[cur_svc] = idx
                continue
            if cur_svc and re.match(r'^\s*\}', line):
                cur_svc = None
                continue
            if cur_svc:
                mr = re.match(r'^\s*rpc\s+([A-Za-z_]\w*)\s*\(([^)]+)\)\s*returns\s*\(([^)]+)\)', line)
                if mr:
                    rpc_name, req, resp = mr.group(1), mr.group(2).strip(), mr.group(3).strip()
                    svc_rpcs[cur_svc].append({
                        'kind': 'rpc',
                        'name': rpc_name,
                        'sig': f"rpc {rpc_name}({req}) → {resp}",
                        'doc': '',
                        'line': idx,
                    })
            mm = re.match(r'^\s*message\s+([A-Za-z_]\w*)\s*\{', line)
            if mm:
                mname = mm.group(1)
                fields = []
                for j in range(idx, min(idx + 35, len(lines))):
                    fl = lines[j]
                    if '}' in fl:
                        break
                    mf = re.match(r'^\s*(repeated\s+|optional\s+)?([\w.<>,\s]+?)\s+([a-zA-Z_]\w*)\s*=\s*(\d+)', fl)
                    if mf:
                        fields.append({
                            'kind': 'field',
                            'name': mf.group(3),
                            'sig': f"{(mf.group(1) or '')}{mf.group(2).strip()} {mf.group(3)} = {mf.group(4)}",
                            'doc': '',
                            'line': j + 1,
                        })
                symbols.append({
                    'name': mname,
                    'kind': 'proto message',
                    'category': 'proto',
                    'categories': ['proto', 'model'],
                    'badge_class': 'k-mixin',
                    'file': rel,
                    'line': idx,
                    'module': 'proto',
                    'doc': f'Protobuf-сообщение ({len(fields)} полей)',
                    'members': fields[:24],
                })
        for svc, rpcs in svc_rpcs.items():
            symbols.append({
                'name': svc,
                'kind': 'gRPC service',
                'category': 'proto',
                'categories': ['proto', 'endpoint'],
                'badge_class': 'k-sealed',
                'file': rel,
                'line': svc_line[svc],
                'module': 'proto',
                'doc': f'gRPC-сервис из {rel} ({len(rpcs)} RPC методов)',
                'members': rpcs,
            })
            hierarchies.append({
                'base': svc,
                'kind': 'gRPC service',
                'file': rel,
                'line': svc_line[svc],
                'module': 'proto',
                'doc': f'RPC-контракт сервиса {svc}',
                'children': [
                    {'name': r['name'], 'rel': 'rpc', 'kind': 'rpc', 'file': rel, 'line': r['line'], 'module': 'proto', 'doc': r['sig']}
                    for r in rpcs
                ],
            })
    return symbols, hierarchies


def extract_js_and_templates(repo: Path) -> tuple[list[dict], list[dict], dict]:
    symbols: list[dict] = []
    files_data: list[dict] = []
    stats = {'js_files': 0, 'js_loc': 0, 'js_test_files': 0, 'js_test_cases': 0, 'templates': 0}

    js_root = repo / 'engine' / 'static' / 'js'
    if js_root.exists():
        for p in sorted(js_root.rglob('*.js')):
            if any(sk in p.name.lower() or sk in p.parts for sk in SKIP_JS_PARTS):
                continue
            rel = str(p.relative_to(repo))
            text = p.read_text(encoding='utf-8', errors='replace')
            lines = text.splitlines()
            stats['js_files'] += 1
            stats['js_loc'] += len(lines)
            funcs = re.findall(r'^\s*(?:async\s+)?function\s+([A-Za-z_$]\w*)\s*\(([^)]*)\)', text, re.M)
            exports = re.findall(r'window\.([A-Za-z_$]\w*)\s*=', text)
            members = [
                {'kind': 'fn', 'name': fn, 'sig': f"function {fn}({params[:70]})", 'doc': '', 'line': 1}
                for fn, params in funcs[:28]
            ]
            files_data.append({
                'file': rel, 'module': 'engine/static', 'loc': len(lines),
                'classes': list(dict.fromkeys(exports))[:6],
                'functions': [fn for fn, _ in funcs[:6]],
            })
            symbols.append({
                'name': p.name,
                'kind': 'JS модуль',
                'category': 'js',
                'categories': ['js'],
                'badge_class': 'k-native',
                'file': rel,
                'line': 1,
                'module': 'engine/static',
                'doc': f'Фронтенд JS ({len(lines)} строк, {len(funcs)} функций)',
                'extra_pills': [f'window.{e}' for e in list(dict.fromkeys(exports))[:6]],
                'members': members,
            })

    js_tests_root = repo / 'engine' / 'tests_js'
    if js_tests_root.exists():
        for p in sorted(js_tests_root.rglob('*.test.*')):
            stats['js_test_files'] += 1
            txt = p.read_text(encoding='utf-8', errors='replace')
            stats['js_test_cases'] += len(re.findall(r'\b(?:test|it)\s*\(', txt))

    tpl_root = repo / 'engine' / 'templates'
    if tpl_root.exists():
        by_dir: dict[str, list[Path]] = defaultdict(list)
        for p in sorted(tpl_root.rglob('*.html')):
            stats['templates'] += 1
            rel = p.relative_to(tpl_root)
            grp = rel.parts[0] if len(rel.parts) > 1 else 'root'
            by_dir[grp].append(p)
        for grp, tfiles in sorted(by_dir.items()):
            symbols.append({
                'name': f'templates/{grp}',
                'kind': 'HTML шаблоны',
                'category': 'template',
                'categories': ['template'],
                'badge_class': 'k-native',
                'file': str(tfiles[0].relative_to(repo)),
                'line': 1,
                'module': 'engine/templates',
                'doc': f'Группа Django-шаблонов ({len(tfiles)} HTML файлов)',
                'members': [
                    {'kind': 'html', 'name': tf.name, 'sig': str(tf.relative_to(repo)), 'doc': '', 'line': 1}
                    for tf in tfiles[:30]
                ],
            })

    return symbols, files_data, stats


def build_index(repo: Path) -> dict:
    own_py: list[Path] = []
    common_py: list[Path] = []
    test_py: list[Path] = []

    for p in sorted(repo.rglob('*.py')):
        rel_parts = p.relative_to(repo).parts
        if is_skipped_path(rel_parts):
            continue
        rel = str(p.relative_to(repo))
        if rel_parts[0] == 'common':
            if not is_test_file(rel):
                common_py.append(p)
        elif is_test_file(rel):
            test_py.append(p)
        else:
            own_py.append(p)

    get_module = make_module_resolver(own_py, repo)

    # Map known local module names for resolving imports accurately
    known_top: set[str] = set()
    stem_to_mod: dict[str, str] = {}
    for p in own_py:
        rel_parts = p.relative_to(repo).parts
        mod = get_module(rel_parts)
        known_top.add(rel_parts[0].replace('.py', ''))
        stem_to_mod[p.stem] = mod
        if len(rel_parts) >= 2:
            stem_to_mod[f"{rel_parts[0]}.{p.stem}"] = mod
            if len(rel_parts) >= 3:
                stem_to_mod[f"{rel_parts[0]}.{rel_parts[1]}"] = mod

    module_deps: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    module_stats: dict[str, dict[str, int]] = defaultdict(lambda: {'files': 0, 'loc': 0, 'classes': 0, 'functions': 0})
    files_data: list[dict] = []
    symbols: list[dict] = []
    classes_all: list[dict] = []
    env_vars_all: list[dict] = []
    env_seen: set[str] = set()
    used_common_stems: set[str] = set()

    total_loc = 0
    total_classes = 0
    total_funcs = 0
    total_endpoints = 0

    def resolve_import(mod_path: str) -> str | None:
        parts = mod_path.split('.')
        top = parts[0]
        if top == 'common':
            if len(parts) >= 2:
                used_common_stems.add(parts[1])
                return f"common/{parts[1]}"
            return 'common'
        if top == 'engine' and len(parts) >= 2:
            two = f"engine.{parts[1]}"
            if two in stem_to_mod:
                return stem_to_mod[two]
            if parts[1].startswith('admin'):
                return 'engine/admin'
            if 'view' in parts[1]:
                return 'engine/views'
            return 'engine/core'
        if len(parts) >= 2 and f"{parts[0]}.{parts[1]}" in stem_to_mod:
            return stem_to_mod[f"{parts[0]}.{parts[1]}"]
        if top in known_top:
            return stem_to_mod.get(top, top)
        return None

    def parse_py_file(p: Path, is_common: bool = False):
        nonlocal total_loc, total_classes, total_funcs, total_endpoints
        rel_parts = p.relative_to(repo).parts
        rel = str(p.relative_to(repo))
        mod = get_module(rel_parts)
        text = p.read_text(encoding='utf-8', errors='replace')
        lines = text.splitlines()
        try:
            tree = ast.parse(text, filename=rel)
        except SyntaxError:
            return

        if not is_common:
            total_loc += len(lines)
            for ev in extract_env_vars_from_tree(tree, rel):
                if ev['name'] not in env_seen:
                    env_seen.add(ev['name'])
                    env_vars_all.append(ev)

            if p.name == 'urls.py' or p.name.endswith('_urls.py'):
                url_syms = extract_django_urls(tree, rel, mod)
                symbols.extend(url_syms)
                total_endpoints += len(url_syms)

            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        tm = resolve_import(alias.name)
                        if tm and tm != mod:
                            module_deps[mod][tm] += 1
                elif isinstance(node, ast.ImportFrom) and node.module:
                    if node.module == 'common':
                        for a in node.names:
                            used_common_stems.add(a.name)
                    tm = resolve_import(node.module)
                    if tm and tm != mod:
                        module_deps[mod][tm] += 1

        file_classes: list[str] = []
        file_funcs: list[str] = []
        is_generated_pb = p.stem.endswith('_pb2') or p.stem.endswith('_pb2_grpc')

        for node in tree.body:
            if isinstance(node, ast.ClassDef):
                if node.name.startswith('_') and not node.name.startswith('__'):
                    continue
                bases = [safe_unparse(b) for b in node.bases if safe_unparse(b)]
                decs = [safe_unparse(d) for d in node.decorator_list if safe_unparse(d)]
                doc = clean_doc(node)

                members: list[dict] = []
                for item in node.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        if item.name.startswith('_') and item.name not in ('__init__', '__call__', '__aenter__', '__aexit__'):
                            continue
                        m_decs = [safe_unparse(d) for d in item.decorator_list]
                        kind = 'async' if isinstance(item, ast.AsyncFunctionDef) else 'method'
                        if 'property' in m_decs:
                            kind = 'prop'
                        elif 'staticmethod' in m_decs:
                            kind = 'static'
                        elif 'classmethod' in m_decs:
                            kind = 'cls'
                        ret = f" → {safe_unparse(item.returns)}" if item.returns else ''
                        sig = f"{item.name}{format_args(item.args)}{ret}"
                        members.append({
                            'kind': kind,
                            'name': item.name,
                            'sig': sig[:160],
                            'doc': clean_doc(item)[:220],
                            'line': item.lineno,
                        })
                    elif isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name) and not item.target.id.startswith('_'):
                        ftype = safe_unparse(item.annotation)
                        members.append({
                            'kind': 'field',
                            'name': item.target.id,
                            'sig': f"{item.target.id}: {ftype}"[:120],
                            'doc': '',
                            'line': item.lineno,
                        })
                    elif isinstance(item, ast.Assign):
                        val_s = safe_unparse(item.value)
                        if any(k in val_s for k in ('Column(', 'mapped_column(', 'models.', 'Field(', 'relationship(')):
                            for t in item.targets:
                                if isinstance(t, ast.Name) and not t.id.startswith('_'):
                                    members.append({
                                        'kind': 'col',
                                        'name': t.id,
                                        'sig': f"{t.id} = {val_s[:80]}",
                                        'doc': '',
                                        'line': item.lineno,
                                    })

                non_fields = [m for m in members if m['kind'] not in ('field', 'col')]
                fields = [m for m in members if m['kind'] in ('field', 'col')]
                trimmed_members = non_fields[:28] + fields[:16]

                base_simple = {b.split('.')[-1].split('[')[0] for b in bases}
                is_model = bool(base_simple & MODEL_BASES) or any('Model' in b or b == 'Base' for b in base_simple)
                is_grpc = node.name.endswith('Servicer') or any('Servicer' in b for b in bases)
                is_handler = any('View' in b or 'Middleware' in b or 'Filter' in b for b in base_simple)

                cats = ['common'] if is_common else ['class']
                kind_label = 'common class' if is_common else 'class'
                badge = 'k-native' if is_common else ''
                if is_grpc:
                    cats.extend(['proto', 'endpoint'])
                    kind_label = 'gRPC Servicer'
                    badge = 'k-sealed'
                elif is_model:
                    cats.append('model')
                    kind_label = 'model / schema' if not is_common else 'common model'
                    badge = 'k-mixin'
                elif is_handler:
                    cats.append('endpoint')
                    kind_label = 'handler / view'
                    badge = 'k-sealed'

                sym = {
                    'name': node.name,
                    'kind': kind_label,
                    'category': cats[0],
                    'categories': list(dict.fromkeys(cats)),
                    'badge_class': badge,
                    'file': rel,
                    'line': node.lineno,
                    'module': mod,
                    'bases': bases,
                    'decorators': decs,
                    'doc': doc,
                    'members': trimmed_members,
                }
                if not is_generated_pb or is_grpc:
                    symbols.append(sym)
                if not is_common:
                    file_classes.append(node.name)
                    classes_all.append(sym)
                    total_classes += 1
                    if is_grpc or is_handler:
                        total_endpoints += 1

            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if is_common or is_generated_pb:
                    continue
                if node.name.startswith('_') and len(lines) > 120:
                    continue
                decs = [safe_unparse(d) for d in node.decorator_list if safe_unparse(d)]
                ret = f" → {safe_unparse(node.returns)}" if node.returns else ''
                is_async = isinstance(node, ast.AsyncFunctionDef)
                sig = f"{'async ' if is_async else ''}def {node.name}{format_args(node.args)}{ret}"
                is_ep = any(any(h in d for h in ENDPOINT_DECORATOR_HINTS) for d in decs)
                if p.name in ('views.py', 'mobile_api.py') or 'views' in rel_parts or 'handlers' in rel_parts:
                    if not node.name.startswith('_') and node.args.args and node.args.args[0].arg in ('request', 'message', 'callback', 'event', 'update'):
                        is_ep = True
                route = extract_route_from_decorators(decs)
                cats = ['func']
                kind_label = 'async fn' if is_async else 'function'
                badge = 'k-provider'
                if is_ep:
                    cats.insert(0, 'endpoint')
                    kind_label = 'endpoint / handler'
                    badge = 'k-sealed'
                    total_endpoints += 1

                symbols.append({
                    'name': node.name,
                    'kind': kind_label,
                    'category': cats[0],
                    'categories': cats,
                    'badge_class': badge,
                    'file': rel,
                    'line': node.lineno,
                    'module': mod,
                    'decorators': decs,
                    'route': route,
                    'sig': sig[:150],
                    'doc': clean_doc(node),
                    'members': [],
                })
                file_funcs.append(node.name)
                total_funcs += 1

        if not is_common:
            module_stats[mod]['files'] += 1
            module_stats[mod]['loc'] += len(lines)
            module_stats[mod]['classes'] += len(file_classes)
            module_stats[mod]['functions'] += len(file_funcs)
            files_data.append({
                'file': rel,
                'module': mod,
                'loc': len(lines),
                'classes': file_classes,
                'functions': file_funcs,
            })

    for p in own_py:
        parse_py_file(p, is_common=False)

    common_indexed = 0
    for p in common_py:
        rel_parts = p.relative_to(repo).parts
        if p.stem in used_common_stems or (len(rel_parts) >= 2 and rel_parts[1] in used_common_stems) or p.stem in ('models', 'database', 'db', 'schemas'):
            parse_py_file(p, is_common=True)
            common_indexed += 1

    proto_syms, proto_hiers = extract_proto_files(repo)
    symbols.extend(proto_syms)

    js_syms, js_files, web_stats = extract_js_and_templates(repo)
    symbols.extend(js_syms)
    for jf in js_files:
        files_data.append(jf)
        module_stats['engine/static']['files'] += 1
        module_stats['engine/static']['loc'] += jf['loc']
        module_stats['engine/static']['functions'] += len(jf['functions'])

    for ev in sorted(env_vars_all, key=lambda x: x['name']):
        symbols.append({
            'name': ev['name'],
            'kind': 'ENV variable',
            'category': 'config',
            'categories': ['config'],
            'badge_class': 'k-native',
            'file': ev['file'],
            'line': ev['line'],
            'module': get_module(Path(ev['file']).parts),
            'sig': f"default: {ev['default']}" if ev['default'] else 'env var',
            'doc': f"Переменная окружения, читается в {ev['file']}:{ev['line']}",
            'members': [],
        })

    rev_deps: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for src, targets in module_deps.items():
        for dst, cnt in targets.items():
            rev_deps[dst][src] = cnt

    proj_classes = {c['name']: c for c in classes_all}
    inheritors: dict[str, list[dict]] = defaultdict(list)
    for c in classes_all:
        for b in c.get('bases', []):
            b_clean = b.split('[')[0].split('.')[-1]
            if b_clean in proj_classes or b_clean in NOTABLE_EXTERNAL_BASES or b in NOTABLE_EXTERNAL_BASES or b_clean.endswith('Servicer'):
                inheritors[b_clean].append({
                    'name': c['name'],
                    'rel': 'extends',
                    'kind': c['kind'],
                    'file': c['file'],
                    'line': c['line'],
                    'module': c['module'],
                    'doc': c['doc'][:180],
                })

    hierarchies = list(proto_hiers)
    for base_name, children in sorted(inheritors.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        if base_name not in proj_classes and len(children) < 2 and not base_name.endswith('Servicer'):
            continue
        base = proj_classes.get(base_name)
        hierarchies.append({
            'base': base_name,
            'kind': base['kind'] if base else 'base class / framework',
            'file': base['file'] if base else '',
            'line': base['line'] if base else 0,
            'module': base['module'] if base else 'framework',
            'doc': base['doc'] if base else f'Базовый класс ({len(children)} наследников в проекте)',
            'children': sorted(children, key=lambda x: x['name'])[:36],
        })

    # If a service has few class hierarchies, also group key classes with >= 4 methods as structural diagrams
    if len(hierarchies) < 3:
        for c in sorted(classes_all, key=lambda x: -len(x.get('members', []))):
            meths = [m for m in c.get('members', []) if m['kind'] in ('method', 'async', 'static', 'cls')]
            if len(meths) >= 3 and not any(h['base'] == c['name'] for h in hierarchies):
                hierarchies.append({
                    'base': c['name'],
                    'kind': f"{c['kind']} (методы)",
                    'file': c['file'],
                    'line': c['line'],
                    'module': c['module'],
                    'doc': c['doc'] or f"Ключевой класс ({len(meths)} публичных методов)",
                    'children': [
                        {'name': m['name'], 'rel': m['kind'], 'kind': m['kind'], 'file': c['file'], 'line': m['line'], 'module': c['module'], 'doc': m['sig']}
                        for m in meths[:24]
                    ],
                })
                if len(hierarchies) >= 6:
                    break

    test_cases = 0
    for tf in test_py:
        txt = tf.read_text(encoding='utf-8', errors='replace')
        test_cases += len(re.findall(r'^\s*(?:async\s+)?def\s+test_\w+', txt, re.M))

    cat_counts = defaultdict(int)
    for s in symbols:
        for c in s.get('categories', [s.get('category')]):
            cat_counts[c] += 1

    chip_defs = [
        ('all', 'Все'),
        ('endpoint', 'Эндпоинты / Хендлеры'),
        ('class', 'Классы'),
        ('func', 'Функции'),
        ('model', 'Модели / Схемы'),
        ('proto', 'gRPC / Proto'),
        ('js', 'JS модули'),
        ('template', 'HTML шаблоны'),
        ('config', 'Env / Конфиг'),
        ('common', 'common (submodule)'),
    ]
    catalog_kinds = [
        {'key': k, 'label': lbl if k == 'all' else f'{lbl} ({cat_counts[k]})'}
        for k, lbl in chip_defs
        if k == 'all' or cat_counts[k] > 0
    ]

    stats = {
        'files': len(own_py),
        'loc': total_loc,
        'classes': total_classes,
        'functions': total_funcs,
        'endpoints': total_endpoints,
        'modules': len(module_stats),
        'hierarchies': len(hierarchies),
        'env_vars': len(env_vars_all),
        'test_files': len(test_py) + web_stats['js_test_files'],
        'test_cases': test_cases + web_stats['js_test_cases'],
        'py_test_files': len(test_py),
        'py_test_cases': test_cases,
        'common_files': common_indexed,
        **web_stats,
    }

    return {
        'meta': git_info(repo),
        'stats': stats,
        'module_kpi_labels': ['Файлов', 'Строк кода', 'Классов', 'Функций'],
        'catalog_kinds': catalog_kinds,
        'modules': [
            {
                'name': m,
                'files': st['files'],
                'loc': st['loc'],
                'classes': st['classes'],
                'functions': st['functions'],
                'imports': dict(sorted(module_deps[m].items(), key=lambda x: -x[1])),
                'imported_by': dict(sorted(rev_deps[m].items(), key=lambda x: -x[1])),
            }
            for m, st in sorted(module_stats.items())
        ],
        'hierarchies': hierarchies,
        'symbols': symbols,
        'env_vars': sorted(env_vars_all, key=lambda x: x['name']),
        'files': files_data,
    }


def main():
    repo = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else DEFAULT_REPO
    out_dir = GUIDE_DIR / 'data'
    out_dir.mkdir(parents=True, exist_ok=True)
    index = build_index(repo)
    out_js = out_dir / 'codebase.js'
    payload = 'window.MI_CODEBASE = ' + json.dumps(index, ensure_ascii=False, separators=(',', ':')) + ';\n'
    out_js.write_text(payload, encoding='utf-8')
    print(f"Wrote {out_js} ({len(payload) // 1024} KB): {index['stats']}")


if __name__ == '__main__':
    main()
