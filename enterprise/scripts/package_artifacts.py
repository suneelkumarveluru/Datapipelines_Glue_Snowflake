"""Create deterministic zip of the Glue Python package; excludes local caches."""
import argparse
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED, ZipInfo


def package(root, destination):
    root, destination = Path(root), Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(destination, 'w') as archive:
        for path in sorted(root.glob('retail_pipeline/*.py')):
            info = ZipInfo(path.relative_to(root).as_posix())
            info.compress_type = ZIP_DEFLATED
            archive.writestr(info, path.read_bytes())
    return destination


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='build/retail_pipeline.zip')
    args = parser.parse_args()
    print(package(Path(__file__).resolve().parents[1] / 'src', args.output))
