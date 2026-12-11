'''Layered ``.env`` files shared by every settings class.

A scraper host loads four layers, later files overriding earlier
ones:

1. ``.env``         single-file fallback for a host that has not
                    been split yet; every other layer overrides it.
2. ``.env.base``    fleet-wide settings, identical on every host.
3. ``.env.secrets`` credentials and DSNs, normally identical on
                    every host. Keep this file mode 0600.
4. ``.env.host``    per-host capacity knobs, metrics ports and
                    host-side paths.

Real environment variables override all four, and command line
flags override those. A missing file is ignored, so a host only
needs the layers it uses and an unmigrated host keeps working from
``.env`` alone.

Every settings class must point ``env_file`` at :data:`ENV_FILES`
rather than at a literal ``'.env'``; a literal one silently skips
the other layers for that class.
'''

from pathlib import Path

REPO_ROOT: Path = Path(__file__).resolve().parent.parent

ENV_LAYERS: tuple[str, ...] = (
    '.env',
    '.env.base',
    '.env.secrets',
    '.env.host',
)

# Absolute paths first so the layers are found from any working
# directory, then the same names relative to the working directory,
# which keeps a container run from /app and a host-side run from the
# repository root behaving identically.
ENV_FILES: tuple[str, ...] = tuple(
    str(REPO_ROOT / layer) for layer in ENV_LAYERS
) + ENV_LAYERS
