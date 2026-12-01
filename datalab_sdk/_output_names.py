"""How save_output names the files it writes from the path it's given."""

from pathlib import Path

from datalab_sdk.mimetypes import SUPPORTED_EXTENSIONS

# The extensions save_output replaces: the ones it writes, and the input types the
# API reads, so save_output("out/scan.jpg") writes out/scan.md. Any other dot belongs
# to the name (a stem such as "v1.2.report").
_REPLACED_EXTENSIONS = {
    ".md",
    ".txt",
    ".json",
    ".xml",
    ".tif",
    ".htm",
    *SUPPORTED_EXTENSIONS,
}


def output_file(path: Path, suffix: str) -> Path:
    """`path` with `suffix` added, keeping every dot in the name except one known extension."""
    if path.suffix.lower() in _REPLACED_EXTENSIONS:
        path = path.with_suffix("")
    return path.with_name(path.name + suffix)


def exact_output_base(base: Path) -> Path:
    """A path that save_output uses whole as the base name, dots and all
    (report.json gives report.json.md, not report.md)."""
    return base.with_name(base.name + ".md")
