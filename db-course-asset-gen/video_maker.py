"""Create short food video clips from generated images using ffmpeg."""

import subprocess
from pathlib import Path

import ffmpeg


def create_slideshow(
    images: list[str | Path],
    output_path: str | Path,
    fps: int = 24,
    duration_per_image: float = 3.0,
    crossfade: float = 0.5,
    resolution: str = "1280x720",
    codec: str = "libx264",
    preset: str = "medium",
    crf: int = 23,
) -> Path:
    """Create a crossfade slideshow video from images.

    Uses ffmpeg xfade filter for smooth transitions between images.
    """
    if len(images) < 2:
        return create_ken_burns(images[0], output_path, duration=duration_per_image * 3,
                                resolution=resolution, codec=codec, preset=preset, crf=crf)

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    images = [str(Path(i).resolve()) for i in images]
    duration = duration_per_image

    # Build ffmpeg command with xfade transitions
    # For N images, we need N-1 xfade filters
    n = len(images)

    # Input files
    inputs = []
    for img in images:
        inputs.extend(["-loop", "1", "-t", str(duration), "-i", img])

    if n == 2:
        # Simple case: two inputs with one xfade
        xfade_offset = duration - crossfade
        cmd = (
            ffmpeg
            .input(images[0], loop=1, t=duration)
            .output(
                ffmpeg.input(images[1], loop=1, t=duration),
                f=str(output_path),
                filter_complex=f"[0:v]scale={resolution}:force_original_aspect_ratio=decrease,pad={resolution}:(ow-iw)/2:(oh-ih)/2,setsar=1[v0];[1:v]scale={resolution}:force_original_aspect_ratio=decrease,pad={resolution}:(ow-iw)/2:(oh-ih)/2,setsar=1[v1];[v0][v1]xfade=transition=fade:duration={crossfade}:offset={xfade_offset}[v]",
                map="[v]",
                vcodec=codec,
                preset=preset,
                crf=crf,
                r=fps,
                **{"pix_fmt": "yuv420p"},
            )
            .overwrite_output()
        )
        cmd.run(quiet=True)
    else:
        # Multiple images: chain xfade filters
        filter_parts = []
        # Scale all inputs
        for i in range(n):
            filter_parts.append(
                f"[{i}:v]scale={resolution}:force_original_aspect_ratio=decrease,"
                f"pad={resolution}:(ow-iw)/2:(oh-ih)/2,setsar=1[v{i}]"
            )

        # Chain xfade transitions
        xfade_offset = duration - crossfade
        prev = "v0"
        for i in range(1, n):
            out = f"xf{i}" if i < n - 1 else "v"
            offset = xfade_offset + (i - 1) * (duration - crossfade)
            filter_parts.append(
                f"[{prev}][v{i}]xfade=transition=fade:duration={crossfade}:offset={offset}[{out}]"
            )
            prev = out

        filter_complex = ";".join(filter_parts)

        # Build raw ffmpeg command
        cmd_args = ["ffmpeg", "-y"]
        for img in images:
            cmd_args.extend(["-loop", "1", "-t", str(duration), "-i", img])
        cmd_args.extend([
            "-filter_complex", filter_complex,
            "-map", "[v]",
            "-vcodec", codec,
            "-preset", preset,
            "-crf", str(crf),
            "-r", str(fps),
            "-pix_fmt", "yuv420p",
            str(output_path),
        ])
        subprocess.run(cmd_args, check=True, capture_output=True)

    return output_path


def create_ken_burns(
    image: str | Path,
    output_path: str | Path,
    duration: float = 5.0,
    resolution: str = "1280x720",
    fps: int = 24,
    codec: str = "libx264",
    preset: str = "medium",
    crf: int = 23,
    zoom: float = 1.2,
) -> Path:
    """Create a Ken Burns (slow zoom) video from a single image."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    image = str(Path(image).resolve())

    # Zoom from 1.0 to `zoom` over the duration
    total_frames = int(duration * fps)
    filter_complex = (
        f"[0:v]scale={resolution}:force_original_aspect_ratio=decrease,"
        f"pad={resolution}:(ow-iw)/2:(oh-ih)/2,setsar=1,"
        f"zoompan=z='min({zoom}+0.001*on\\,1.5)':d={total_frames}:s={resolution}:fps={fps},"
        f"format=yuv420p[v]"
    )

    cmd = (
        ffmpeg
        .input(image, loop=1, t=duration)
        .output(
            str(output_path),
            filter_complex=filter_complex,
            map="[v]",
            vcodec=codec,
            preset=preset,
            crf=crf,
            **{"t": duration},
        )
        .overwrite_output()
    )
    cmd.run(quiet=True)
    return output_path


def create_videos_for_cuisine(
    images: list[Path],
    output_dir: str | Path,
    cuisine: str = "",
    fps: int = 24,
    duration_per_image: float = 3.0,
    crossfade: float = 0.5,
    resolution: str = "1280x720",
) -> list[Path]:
    """Create videos from a group of dish images for one cuisine.

    Creates one slideshow per cuisine (if 2+ images) or Ken Burns per image.
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    results = []

    if len(images) >= 2:
        # Slideshow with crossfade
        safe_name = cuisine.replace(" ", "_").lower() if cuisine else "mixed"
        out = output_dir / f"{safe_name}_slideshow.mp4"
        create_slideshow(
            images, out, fps=fps, duration_per_image=duration_per_image,
            crossfade=crossfade, resolution=resolution,
        )
        results.append(out)
    elif len(images) == 1:
        safe_name = cuisine.replace(" ", "_").lower() if cuisine else "single"
        out = output_dir / f"{safe_name}_kenburns.mp4"
        create_ken_burns(images[0], out, duration=duration_per_image * 3, resolution=resolution)
        results.append(out)

    return results
