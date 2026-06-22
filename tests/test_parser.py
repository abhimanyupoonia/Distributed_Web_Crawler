import pytest
from parser.html_parser import HTMLParser

def test_html_parser():
    html = """
    <html>
        <head>
            <title>  Test Document  </title>
            <meta name="description" content="A comprehensive testing page.">
            <style>
                body { color: red; }
            </style>
        </head>
        <body>
            <header>
                <nav><a href="/home">Home</a></nav>
            </header>
            <h1>Main Title</h1>
            <h2>Section 1</h2>
            <p>This is the first paragraph with some visible text content.</p>
            
            <a href="https://external.com/page">External Site</a>
            <a href="/about-us">About Us</a>
            <a href="mailto:contact@test.com">Mail Link</a>
            <a href="#section-2">Anchor Link</a>
            <a href="/doc.pdf">PDF File</a>
            
            <img src="/assets/image.png" alt="Test Image">
            
            <script>
                console.log("This script text should be removed");
            </script>
        </body>
    </html>
    """
    
    base_url = "https://mywebsite.com/index.html"
    results = HTMLParser.parse(html, base_url)
    
    assert results["title"] == "Test Document"
    assert results["meta_description"] == "A comprehensive testing page."
    
    assert "Main Title" in results["headings"]["h1"]
    assert "Section 1" in results["headings"]["h2"]
    
    assert "https://external.com/page" in results["links"]
    assert "https://mywebsite.com/about-us" in results["links"]
    
    assert "https://mywebsite.com/home" in results["links"]
    
    assert "mailto:contact@test.com" not in results["links"]
    assert "https://mywebsite.com/index.html#section-2" not in results["links"]
    assert "https://mywebsite.com/doc.pdf" not in results["links"]
    
    assert "https://mywebsite.com/assets/image.png" in results["images"]
    
    content = results["content"]
    assert "Main Title" in content
    assert "visible text content" in content
    assert "console.log" not in content
    assert "color: red" not in content