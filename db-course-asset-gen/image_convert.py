"""Convert ComfyUI PNG output to JPEG for bandwidth savings."""
import io
from pathlib import Path
from PIL import Image


def png_bytes_to_jpg(png_bytes: bytes, quality: int = 88) -> bytes:
    img = Image.open(io.BytesIO(png_bytes))
    if img.mode in ("RGBA", "P"):
        bg = Image.new("RGB", img.size, (255, 255, 255))
        if img.mode == "P":
            img = img.convert("RGBA")
        bg.paste(img, mask=img.split()[-1] if img.mode == "RGBA" else None)
        img = bg
    elif img.mode != "RGB":
        img = img.convert("RGB")
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=quality, optimize=True)
    return buf.getvalue()


def convert_file_to_jpg_bytes(path: str | Path, quality: int = 88) -> bytes:
    return png_bytes_to_jpg(Path(path).read_bytes(), quality=quality)
