"""Image thumbnail generation handler powered by Pillow."""

import io

from PIL import Image, UnidentifiedImageError

from app.domain.exceptions import PermanentJobError
from app.workers.handlers.base import HandlerResult, JobContext, JobHandler


class ImageThumbnailHandler(JobHandler):
    """Resizes uploaded images into bounded thumbnails while preserving aspect ratio."""

    job_type = "image_thumbnail"

    def execute(self, ctx: JobContext) -> HandlerResult:
        ctx.check_cancelled()
        ctx.report_progress(15)

        max_width = int(ctx.options.get("max_width", 256))
        max_height = int(ctx.options.get("max_height", 256))
        if max_width < 16 or max_height < 16 or max_width > 4096 or max_height > 4096:
            raise PermanentJobError(
                "Thumbnail dimensions must be between 16 and 4096 pixels",
                error_code="INVALID_THUMBNAIL_OPTIONS",
            )

        try:
            with Image.open(ctx.input_path) as img:
                orig_width, orig_height = img.size
                orig_format = (img.format or "PNG").upper()
                ctx.report_progress(45)

                working = img.copy()
                working.thumbnail((max_width, max_height))
                thumb_width, thumb_height = working.size

                ctx.check_cancelled()
                ctx.report_progress(75)

                target_format = "PNG" if orig_format not in {"JPEG", "JPG", "WEBP"} else orig_format
                if target_format == "JPG":
                    target_format = "JPEG"
                if target_format == "JPEG" and working.mode in {"RGBA", "P"}:
                    working = working.convert("RGB")

                buf = io.BytesIO()
                working.save(buf, format=target_format)
                ext = "jpg" if target_format == "JPEG" else target_format.lower()
                mime = f"image/{'jpeg' if ext == 'jpg' else ext}"
        except (UnidentifiedImageError, OSError) as exc:
            raise PermanentJobError(
                f"Input file is not a valid readable image: {exc}",
                error_code="INVALID_IMAGE",
            ) from exc

        stored = ctx.storage.save_output_bytes(
            ctx.job_id,
            f"thumbnail.{ext}",
            buf.getvalue(),
            content_type=mime,
        )
        ctx.report_progress(95)

        return HandlerResult(
            output_relative_path=stored.relative_path,
            output_content_type=mime,
            metadata={
                "original_size": {"width": orig_width, "height": orig_height},
                "thumbnail_size": {"width": thumb_width, "height": thumb_height},
                "format": target_format,
            },
        )
