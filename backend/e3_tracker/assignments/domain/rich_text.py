"""Bounded display structure. Never store or return the remote markup itself."""
import re

from bs4 import BeautifulSoup, Comment, NavigableString

_TAGS = set("p div br hr strong b em i u s del mark code pre kbd sub sup blockquote ul ol li "
            "table caption thead tbody tfoot tr th td h1 h2 h3 h4 h5 h6 a span".split())
_SKIP = set("script style iframe object embed form input button select textarea svg math template noscript head".split())
_COLOR = re.compile(r"#[0-9a-f]{3}(?:[0-9a-f]{3})?|[a-z]{3,24}|rgba?\([0-9%,. ]{5,48}\)")
_RULES = {
    "color": _COLOR, "background-color": _COLOR,
    "font-weight": re.compile(r"[1-9]00|bold|normal|bolder"),
    "font-style": re.compile(r"italic|oblique|normal"),
    "text-decoration": re.compile(r"underline|line-through|underline line-through"),
    "text-align": re.compile(r"left|center|right|justify"),
    "white-space": re.compile(r"pre-wrap|pre-line"),
}


def _format(tag):
    choices = {"color": tag.get("color"), "background-color": tag.get("bgcolor"), "text-align": tag.get("align")}
    for rule in str(tag.get("style", ""))[:1200].split(";"):
        key, _, value = rule.partition(":")
        key = key.strip().lower()
        choices["background-color" if key == "background" else key] = value
    props = {}
    for key, pattern in _RULES.items():
        value = str(choices.get(key) or "").lower().removesuffix("!important").strip()
        if value and pattern.fullmatch(value) and value not in {"transparent", "inherit", "unset", "initial"}:
            props[key] = value
    for attr in ("start", "colspan", "rowspan"):
        value = str(tag.get(attr, ""))
        if re.fullmatch(r"[1-9]\d{0,3}", value) and (attr == "start" or int(value) <= 40):
            props[attr] = int(value)
    if tag.name == "ol" and tag.get("type") in ("1", "a", "A", "i", "I"):
        props["type"] = tag["type"]
    return props


def formatted_content(root, targets=None, limit=20000):
    """Encode text and safe formatting. Fall back to the existing plain text as a whole on overflow."""
    remaining, count = limit, 1200

    def walk(tag, depth):
        nonlocal remaining, count
        result = []
        for child in tag.children:
            count -= 1
            if count < 0 or depth > 24:
                raise ValueError
            if isinstance(child, Comment):
                continue
            if isinstance(child, NavigableString):
                remaining -= len(child)
                if remaining < 0:
                    raise ValueError
                result.append(str(child))
                continue
            if child.name in _SKIP:
                continue
            if child.name == "img":
                if child.get("alt"):
                    result.append(str(child["alt"])[:200])
                continue
            children = walk(child, depth + 1)
            props = _format(child)
            name = child.name if child.name in _TAGS else "span"
            if name == "a":
                url = (targets or {}).get(id(child))
                if url:
                    props["url"] = url
                else:
                    name = "span"
            if name == "span" and not props:
                result.extend(children)
            else:
                result.append([name, props, children])
        return result

    try:
        nodes = walk(root, 0)
        if not any(isinstance(node, list) for node in nodes):
            return []
        return nodes
    except ValueError:
        return []


def feedback_format(value):
    if not value or "<" not in str(value):
        return []
    return formatted_content(BeautifulSoup(str(value), "html.parser"), limit=2500)
