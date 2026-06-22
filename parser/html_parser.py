import re
from typing import Dict, List, Set, Any
from urllib.parse import urljoin, urlparse
from bs4 import BeautifulSoup

class HTMLParser:
    @staticmethod
    def parse(html_content: str, base_url: str) -> Dict[str, Any]:
        """
        Parses HTML and extracts page title, meta description, headings,
        links, images, and cleaned main content.
        """
        soup = BeautifulSoup(html_content, "lxml")
        
        title = ""
        if soup.title and soup.title.string:
            title = soup.title.string.strip()
            
        meta_desc = ""
        desc_tag = (
            soup.find("meta", attrs={"name": "description"}) or 
            soup.find("meta", attrs={"property": "og:description"})
        )
        if desc_tag and desc_tag.get("content"):
            meta_desc = desc_tag["content"].strip()
            
        headings = {
            "h1": [h.get_text().strip() for h in soup.find_all("h1") if h.get_text()],
            "h2": [h.get_text().strip() for h in soup.find_all("h2") if h.get_text()],
            "h3": [h.get_text().strip() for h in soup.find_all("h3") if h.get_text()]
        }
        
        links = set()
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith("#"):
                continue
            
            absolute_url = urljoin(base_url, href)
            
            absolute_url = absolute_url.split("#")[0]
            
            parsed = urlparse(absolute_url)
            if parsed.scheme in ("http", "https"):
                if not re.search(r"\.(jpg|jpeg|png|gif|pdf|zip|tar|gz|mp3|mp4|avi|exe|dmg|iso)$", parsed.path.lower()):
                    links.add(absolute_url)
                    
        images = set()
        for img in soup.find_all("img", src=True):
            src = img["src"].strip()
            if src:
                images.add(urljoin(base_url, src))
                
        for element in soup(["script", "style", "nav", "footer", "header", "noscript"]):
            element.decompose()
            
        text = soup.get_text(separator=" ")
        lines = (line.strip() for line in text.splitlines())
        chunks = (phrase.strip() for line in lines for phrase in line.split("  "))
        cleaned_content = "\n".join(chunk for chunk in chunks if chunk)
        
        return {
            "title": title,
            "meta_description": meta_desc,
            "headings": headings,
            "links": list(links),
            "images": list(images),
            "content": cleaned_content
        }