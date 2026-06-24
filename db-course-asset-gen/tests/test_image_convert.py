import io
from pathlib import Path
from PIL import Image
from image_convert import png_bytes_to_jpg, convert_file_to_jpg_bytes


def _make_png(path):
    Image.new("RGB", (64, 64), (255, 0, 0)).save(path, "PNG")


def test_png_bytes_to_jpg_returns_jpeg(tmp_path):
    src = tmp_path / "x.png"
    _make_png(src)
    jpg = png_bytes_to_jpg(src.read_bytes(), quality=88)
    assert Image.open(io.BytesIO(jpg)).format == "JPEG"


def test_convert_file_to_jpg_bytes(tmp_path):
    src = tmp_path / "y.png"
    _make_png(src)
    out = convert_file_to_jpg_bytes(src, quality=88)
    assert out[:3] == b"\xff\xd8\xff"  # JPEG SOI
