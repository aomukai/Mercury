"""Fit attachment copies to Control Room's JSON and native chat limits."""
import base64
import io
import json
from pathlib import Path

MIB = 1024 * 1024
MAX_BODY = 8 * MIB
MAX_PROMPT = 4 * MIB
MAX_INLINE = 4 * ((2 * MIB + 2) // 3)


class AttachmentError(ValueError):
    pass


def encode_body(body):
    return json.dumps(body, ensure_ascii=False).encode("utf-8")


def _compress(entry, limit):
    from PIL import Image, ImageOps

    try:
        raw = base64.b64decode(entry["data"], validate=True)
        with Image.open(io.BytesIO(raw), formats=("JPEG", "PNG", "WEBP", "GIF")) as source:
            if source.width * source.height > 32_000_000 or getattr(source, "is_animated", False):
                raise AttachmentError("I can't safely shrink this image. Please send a smaller still image.")
            image = ImageOps.exif_transpose(source)
            alpha = "A" in image.getbands() or "transparency" in image.info
            image = image.convert("RGBA" if alpha else "RGB")
            image.info.clear()
        fmt, mime = ("WEBP", "image/webp") if alpha else ("JPEG", "image/jpeg")
        for scale in (1, 0.85, 0.7, 0.55, 0.4, 0.25):
            size = tuple(max(1, round(v * scale)) for v in image.size)
            frame = image if scale == 1 else image.resize(size, Image.Resampling.LANCZOS)
            for quality in (92, 82, 72):
                output = io.BytesIO()
                frame.save(output, fmt, quality=quality)
                if 4 * ((output.tell() + 2) // 3) <= limit:
                    name = Path(entry.get("name") or "image").stem + (".webp" if alpha else ".jpg")
                    return dict(entry, name=name, mime=mime,
                                data=base64.b64encode(output.getvalue()).decode("ascii"))
    except AttachmentError:
        raise
    except (ValueError, OSError, KeyError, Image.DecompressionBombError, SyntaxError) as exc:
        raise AttachmentError("I couldn't resize an attachment. Please resend it as a smaller PNG or JPEG.") from exc
    raise AttachmentError("These images are too large together. Please send them in smaller groups.")


def fit_files(body, *, codex):
    files = list(body["files"])
    images = [i for i, f in enumerate(files) if f.get("mime", "").startswith("image/") and f.get("data")]
    if len(images) > 6:
        raise AttachmentError("Please send at most six images per message.")
    total = len(encode_body(body))
    # The native host appends inline images to the question before validating
    # it. Allow for extracted document text (20k characters) in mixed batches.
    budget = MAX_BODY
    if codex and images:
        budget = MAX_PROMPT - (96 * 1024 if len(images) != len(files) else 0)
    cap = MAX_INLINE if codex else MAX_BODY
    if total <= budget and all(len(files[i]["data"]) <= cap for i in images):
        return files

    # Small originals keep their bytes. Share the remaining space among the
    # larger images, passing unused capacity on to the next one.
    available = budget - total + sum(len(files[i]["data"]) for i in images) - 32 * len(images)
    for left, i in enumerate(sorted(images, key=lambda i: len(files[i]["data"]))):
        limit = min(cap, available // (len(images) - left))
        if limit <= 0:
            raise AttachmentError("These attachments are too large together. Please send them separately.")
        if len(files[i]["data"]) > limit:
            files[i] = _compress(files[i], limit)
        available -= len(files[i]["data"])
    if len(encode_body(dict(body, files=files))) > budget:
        raise AttachmentError("These attachments exceed the message size limit. Please send them separately.")
    return files
