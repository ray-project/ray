"""Write PDF files for the ``read_pdfs`` tests with pypdf's public API."""

import io
from pathlib import Path
from typing import Optional, Sequence


def write_pdf(
    path: Path, pages: Sequence[str], *, user_password: Optional[str] = None
) -> Path:
    """Write a PDF with one page per item of ``pages``, holding that text.

    Args:
        path: Where to write the file.
        pages: Each page's text: ASCII without parentheses or backslashes. An
            empty string writes a page with no text.
        user_password: If not ``None``, encrypt the file with this user
            password. ``""`` encrypts it so that it opens without a password,
            as files that only restrict printing or copying do.

    Returns:
        ``path``.
    """
    from pypdf import PdfWriter
    from pypdf.generic import ContentStream, DictionaryObject, NameObject

    writer = PdfWriter()
    font = DictionaryObject(
        {
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        }
    )
    for text in pages:
        page = writer.add_blank_page(width=612, height=792)
        if not text:
            continue
        page[NameObject("/Resources")] = DictionaryObject(
            {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})}
        )
        content = ContentStream(None, None)
        content.set_data(f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode("ascii"))
        page.replace_contents(content)
    if user_password is not None:
        writer.encrypt(
            user_password=user_password, owner_password="owner", algorithm="AES-128"
        )
    buffer = io.BytesIO()
    writer.write(buffer)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(buffer.getvalue())
    return path
