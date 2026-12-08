"""Download the proposed UCI Online Retail dataset; never overwrite local raw data."""
import argparse
from pathlib import Path, PurePosixPath
import shutil
from urllib.request import Request, urlopen
from zipfile import BadZipFile, ZipFile

from dataset_common import sha256, utc_now, write_json_new

SOURCE_PAGE = "https://archive.ics.uci.edu/dataset/352/online+retail"
ARCHIVE_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"
CITATION = "Chen, D. (2015). Online Retail [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33."


def extract_workbook(archive, output):
    output = Path(output)
    if output.exists():
        raise FileExistsError(output)
    try:
        with ZipFile(archive) as source:
            members = [name for name in source.namelist()
                       if PurePosixPath(name).name == "Online Retail.xlsx"]
            if len(members) != 1:
                raise ValueError("Archive must contain exactly one Online Retail.xlsx")
            # Select a single member, never extractall or use archive paths as destinations.
            with source.open(members[0]) as incoming, output.open("xb") as target:
                shutil.copyfileobj(incoming, target)
    except BadZipFile as exc:
        raise ValueError("Invalid dataset ZIP archive") from exc
    try:
        with ZipFile(output) as workbook:
            if "xl/workbook.xml" not in workbook.namelist():
                raise ValueError("Dataset member is not an XLSX workbook")
    except BadZipFile as exc:
        raise ValueError("Dataset member is not an XLSX workbook") from exc
    return {"file": output.name, "bytes": output.stat().st_size, "sha256": sha256(output)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"))
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    archive = args.output_dir / "online_retail.zip"
    workbook = args.output_dir / "Online Retail.xlsx"
    metadata = args.output_dir / "download_metadata.json"
    for path in (archive, workbook, metadata):
        if path.exists():
            raise FileExistsError("Existing raw file preserved: {}".format(path))
    request = Request(ARCHIVE_URL, headers={"User-Agent": "BigDataCourse-OnlineRetail/1.0"})
    with urlopen(request, timeout=120) as response, archive.open("xb") as stream:
        final_url = response.url
        content_type = response.headers.get("Content-Type")
        shutil.copyfileobj(response, stream, length=1024 * 1024)
    info = extract_workbook(archive, workbook)
    record = {"source_page": SOURCE_PAGE, "archive_url": ARCHIVE_URL,
              "resolved_download_url": final_url, "content_type": content_type,
              "retrieved_at": utc_now(), "doi": "10.24432/C5BW33", "citation": CITATION,
              "license": "CC BY 4.0", "instructor_approval": "pending",
              "archive": {"file": archive.name, "bytes": archive.stat().st_size,
                          "sha256": sha256(archive)}, "workbook": info}
    write_json_new(metadata, record)
    print("DOWNLOAD_COMPLETE:", info, flush=True)


if __name__ == "__main__":
    main()
