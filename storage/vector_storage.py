import re
import math
import httpx
import numpy as np
from typing import List, Dict, Any, Optional
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from database.models import Page
from config import settings

VOCAB = [
    "python", "javascript", "html", "css", "typescript", "golang", "java", "rust", "cpp", "csharp",
    "crawler", "spider", "scraper", "crawling", "scraping", "parse", "beautifulsoup", "soup", "lxml",
    "distributed", "worker", "queue", "scheduler", "concurrency", "async", "asyncio", "aiohttp", "httpx",
    "redis", "postgres", "postgresql", "sqlite", "mysql", "mongodb", "database", "sql", "nosql",
    "api", "fastapi", "flask", "django", "endpoint", "server", "client", "http", "graphql", "rest",
    "docker", "kubernetes", "container", "compose", "deployment", "cloud", "aws", "gcp", "azure",
    "ai", "llm", "rag", "embeddings", "vector", "similarity", "cosine", "prompt", "chatbot", "gpt",
    "gemini", "search", "index", "retrieval", "generation", "model", "inference", "training",
    "web", "website", "url", "link", "domain", "robots", "politeness", "delay", "rate", "limit",
    "data", "engineering", "backend", "frontend", "fullstack", "developer", "programmer", "software",
    "git", "github", "gitlab", "ci", "cd", "test", "pytest", "unit", "integration", "coverage",
    "performance", "speed", "memory", "cpu", "gpu", "scaling", "horizontal", "vertical", "load",
    "balancer", "proxy", "cloudflare", "dns", "ssl", "security", "encryption", "auth", "oauth",
    "token", "jwt", "session", "cookie", "header", "agent", "useragent", "response", "status",
    "success", "failure", "error", "exception", "debug", "log", "logging", "monitoring", "dashboard",
    "chart", "graph", "metric", "analytics", "realtime", "event", "sse", "websocket", "stream",
    "content", "text", "title", "heading", "meta", "description", "keyword", "tag", "image",
    "scraping", "automation", "selenium", "playwright", "puppeteer", "headless", "browser",
    "parallel", "thread", "process", "multiprocessing", "threading", "task", "job", "worker",
    "cluster", "node", "master", "slave", "broker", "rabbitmq", "kafka", "celery", "message",
    "pubsub", "channel", "pattern", "singleton", "factory", "decorator", "generator", "iterator",
    "object", "class", "function", "method", "variable", "type", "typing", "json", "xml", "yaml",
    "regex", "string", "list", "dict", "tuple", "set", "array", "matrix", "tensor", "numpy",
    "pandas", "scikit", "tensorflow", "pytorch", "huggingface", "transformers", "pipeline",
    "semantic", "context", "knowledge", "base", "intelligence", "platform", "system", "agentic",
    "antigravity", "google", "deepmind", "openai", "anthropic", "meta", "llama", "claude", "mistral"
]

class VectorStorage:
    def __init__(self):
        self.vocab = VOCAB
        self.vocab_index = {word: idx for idx, word in enumerate(self.vocab)}
        self.dim = len(self.vocab)

    def _generate_fallback_embedding(self, text: str) -> List[float]:
        """
        Generates a 256-dimensional unit-normalized term frequency vector.
        This provides a high-quality local fallback for keyword semantic overlap.
        """
        if not text:
            return [0.0] * self.dim
            
        words = re.findall(r"\b[a-z]{3,15}\b", text.lower())
        
        counts = [0.0] * self.dim
        for word in words:
            if word in self.vocab_index:
                counts[self.vocab_index[word]] += 1.0
                
        vec = np.array(counts, dtype=np.float32)
        norm = np.linalg.norm(vec)
        
        if norm > 0:
            vec = vec / norm
            
        return vec.tolist()

    async def get_embedding(self, text: str) -> List[float]:
        """
        Generates embedding using the Gemini API.
        Falls back to term frequency vector if key is not configured or fails.
        """
        if not settings.GEMINI_API_KEY:
            return self._generate_fallback_embedding(text)
            
        url = f"https://generativelanguage.googleapis.com/v1beta/models/text-embedding-004:embedContent?key={settings.GEMINI_API_KEY}"
        payload = {
            "model": "models/text-embedding-004",
            "content": {
                "parts": [{"text": text[:2000]}]
            }
        }
        
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(url, json=payload)
                if resp.status_code == 200:
                    data = resp.json()
                    return data["embedding"]["values"]
        except Exception:
            pass
            
        return self._generate_fallback_embedding(text)

    async def search_similar_pages(
        self, 
        session: AsyncSession, 
        query: str, 
        top_k: int = 5
    ) -> List[Dict[str, Any]]:
        """
        Performs a vector similarity search across all crawled pages.
        Computes cosine similarity in-memory using NumPy.
        """
        query_vector = await self.get_embedding(query)
        q_arr = np.array(query_vector, dtype=np.float32)
        q_norm = np.linalg.norm(q_arr)
        
        stmt = select(Page).where(Page.embeddings != None)
        result = await session.execute(stmt)
        pages = result.scalars().all()
        
        if not pages or q_norm == 0:
            return []
            
        scored_pages = []
        for page in pages:
            if not page.embeddings:
                continue
                
            p_arr = np.array(page.embeddings, dtype=np.float32)
            p_norm = np.linalg.norm(p_arr)
            
            if p_norm == 0:
                continue
                
            similarity = float(np.dot(q_arr, p_arr) / (q_norm * p_norm))
            scored_pages.append({
                "page": page,
                "score": similarity
            })
            
        scored_pages.sort(key=lambda x: x["score"], reverse=True)
        return scored_pages[:top_k]

    async def generate_answer(self, context: str, question: str) -> str:
        """
        Generates an answer using the Gemini LLM based on RAG context.
        Falls back to a local search extract summary if key is not configured.
        """
        if not settings.GEMINI_API_KEY:
            sentences = re.split(r"[.!?\n]", context)
            matched_sentences = []
            words = [w.lower() for w in question.split() if len(w) > 3]
            
            for sentence in sentences:
                s_lower = sentence.lower()
                if any(word in s_lower for word in words):
                    matched_sentences.append(sentence.strip())
                    if len(matched_sentences) >= 3:
                        break
                        
            if matched_sentences:
                ans = " ".join(matched_sentences)
                return f"[Offline Standalone RAG Mode]\n\n{ans}"
            else:
                return "[Offline Standalone RAG Mode]\n\nI searched the crawled pages but could not find a specific match for your question. Here is a summary of the matched pages:\n\n" + context[:300] + "..."

        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-1.5-flash:generateContent?key={settings.GEMINI_API_KEY}"
        
        prompt = (
            "You are an AI Web Intelligence assistant. Answer the user's question based strictly on the crawled web page context below. "
            "If the context doesn't contain the answer, say that you don't know based on the crawled pages.\n\n"
            f"--- CRAWLED CONTEXT ---\n{context}\n\n"
            f"--- QUESTION ---\n{question}\n\n"
            "--- ANSWER ---"
        )
        
        payload = {
            "contents": [{
                "parts": [{"text": prompt}]
            }],
            "generationConfig": {
                "temperature": 0.2,
                "maxOutputTokens": 800
            }
        }
        
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.post(url, json=payload)
                if resp.status_code == 200:
                    data = resp.json()
                    return data["candidates"][0]["content"]["parts"][0]["text"]
                else:
                    return f"Error from Gemini API: {resp.text}"
        except Exception as e:
            return f"Failed to reach Gemini API: {str(e)}. Please check your connection."
vector_storage = VectorStorage()