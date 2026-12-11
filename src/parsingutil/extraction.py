"""Extract titles, page content and the legacy metadata envelope."""

def extract_title(result) -> str:
    """Извлекает заголовок страницы из результата."""
    # Пробуем разные способы получить заголовок
    if hasattr(result, 'metadata') and result.metadata:
        if isinstance(result.metadata, dict):
            title = result.metadata.get('title') or result.metadata.get('og:title')
            if title:
                return title.strip()

    # Пробуем извлечь из HTML
    if hasattr(result, 'html') and result.html:
        try:
            from bs4 import BeautifulSoup
            soup = BeautifulSoup(result.html, 'html.parser')
            title_tag = soup.find('title')
            if title_tag:
                return title_tag.get_text().strip()
        except Exception:
            pass

    # Пробуем из markdown (если там есть заголовок)
    if hasattr(result, 'markdown'):
        markdown = None
        if hasattr(result.markdown, 'fit_markdown') and result.markdown.fit_markdown:
            markdown = result.markdown.fit_markdown
        elif hasattr(result.markdown, 'raw_markdown') and result.markdown.raw_markdown:
            markdown = result.markdown.raw_markdown
        elif isinstance(result.markdown, str):
            markdown = result.markdown

        if markdown:
            # Ищем первый заголовок в markdown
            lines = markdown.split('\n')
            for line in lines[:10]:  # Проверяем первые 10 строк
                line = line.strip()
                if line.startswith('# '):
                    return line[2:].strip()
                elif line.startswith('## '):
                    return line[3:].strip()

    return "Без заголовка"

def extract_content(result, content_format: str):
    """Возвращает контент и расширение файла согласно выбранному формату."""
    if content_format == "html":
        html = getattr(result, 'html', None)
        return html, "html"

    if not hasattr(result, 'markdown'):
        return None, "md"

    markdown_obj = result.markdown
    raw_md = None
    fit_md = None

    if hasattr(markdown_obj, 'raw_markdown'):
        raw_md = markdown_obj.raw_markdown
    elif isinstance(markdown_obj, str):
        raw_md = markdown_obj

    if hasattr(markdown_obj, 'fit_markdown'):
        fit_md = markdown_obj.fit_markdown

    if content_format == "raw-md":
        return raw_md or fit_md, "md"

    # filtered-md
    return fit_md or raw_md, "md"


def format_page(content: str, ext: str, normalized_url: str, page_title: str) -> str:
    if ext == "md":
        return f"""---
URL: {normalized_url}
Заголовок: {page_title}
---

{content}
"""
    return f"""<!--
---
URL: {normalized_url}
Заголовок: {page_title}
---
-->
{content}
"""
