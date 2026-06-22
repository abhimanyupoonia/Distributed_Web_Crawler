
let activeJobId = null;
let eventSource = null;
let metricsChart = null;
const chartLimit = 15;
const chartLabels = [];
const crawledData = [];
const queueData = [];

document.addEventListener("DOMContentLoaded", () => {
    initChart();
    startStatusPolling();
    connectSseLogs();
    setupEventListeners();
    fetchResults();
});

function initChart() {
    const ctx = document.getElementById('metrics-chart').getContext('2d');
    metricsChart = new Chart(ctx, {
        type: 'line',
        data: {
            labels: chartLabels,
            datasets: [
                {
                    label: 'Pages Crawled',
                    data: crawledData,
                    borderColor: '#7a8268',
                    backgroundColor: 'rgba(122, 130, 104, 0.05)',
                    borderWidth: 2,
                    tension: 0.3,
                    fill: true,
                    yAxisID: 'y'
                },
                {
                    label: 'Queue Size',
                    data: queueData,
                    borderColor: '#706e69',
                    backgroundColor: 'transparent',
                    borderWidth: 2,
                    borderDash: [5, 5],
                    tension: 0.3,
                    yAxisID: 'y1'
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#475569',
                        font: { family: 'Outfit', size: 11 }
                    }
                }
            },
            scales: {
                x: {
                    grid: { display: false },
                    ticks: { color: '#475569' }
                },
                y: {
                    position: 'left',
                    grid: { color: 'rgba(148, 163, 184, 0.1)' },
                    ticks: { color: '#475569', precision: 0 }
                },
                y1: {
                    position: 'right',
                    grid: { drawOnChartArea: false },
                    ticks: { color: '#475569', precision: 0 }
                }
            }
        }
    });
}

function updateChart(crawledCount, queueSize) {
    const timeStr = new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    
    chartLabels.push(timeStr);
    crawledData.push(crawledCount);
    queueData.push(queueSize);

    if (chartLabels.length > chartLimit) {
        chartLabels.shift();
        crawledData.shift();
        queueData.shift();
    }
    
    metricsChart.update();
}

function startStatusPolling() {
    const poll = async () => {
        try {
            const resp = await fetch("/api/status");
            if (!resp.ok) throw new Error("Status endpoint error");
            const status = await resp.json();
            
            document.getElementById("stat-crawled").textContent = status.pages_crawled;
            document.getElementById("stat-queue").textContent = status.queue_size;
            document.getElementById("stat-workers").textContent = status.active_workers;
            document.getElementById("stat-success-rate").textContent = status.success_rate_percent + "%";
            
            const badge = document.getElementById("global-status-badge");
            const btnStart = document.getElementById("btn-start");
            const btnStop = document.getElementById("btn-stop");
            
            if (status.active_job) {
                activeJobId = status.active_job.id;
                badge.textContent = "Active";
                badge.className = "badge badge-active";
                btnStart.disabled = true;
                btnStop.disabled = false;
            } else {
                activeJobId = null;
                badge.textContent = "Idle";
                badge.className = "badge badge-inactive";
                btnStart.disabled = false;
                btnStop.disabled = true;
            }

            updateChart(status.pages_crawled, status.queue_size);
            
            if (status.active_job || Math.random() < 0.2) {
                fetchResults();
            }
        } catch (err) {
            console.error("Failed to poll status:", err);
        }
    };
    
    poll();
    setInterval(poll, 1500);
}

function connectSseLogs() {
    if (eventSource) {
        eventSource.close();
    }
    
    eventSource = new EventSource("/api/logs");
    const terminal = document.getElementById("log-terminal");
    
    eventSource.onmessage = (event) => {
        try {
            const entry = JSON.parse(event.data);
            appendLogLine(entry.timestamp, entry.level, entry.message);
        } catch (e) {
            console.error("Failed to parse log event:", e);
        }
    };
    
    eventSource.onerror = (err) => {
        console.error("SSE connection dropped, retrying in 5s...", err);
        eventSource.close();
        setTimeout(connectSseLogs, 5000);
    };
}

function appendLogLine(time, level, message) {
    const terminal = document.getElementById("log-terminal");
    const line = document.createElement("div");
    
    let levelClass = "log-info";
    if (level === "WARNING") levelClass = "log-warning";
    if (level === "ERROR") levelClass = "log-error";
    
    line.className = `log-line ${levelClass}`;
    line.innerHTML = `<span class="log-time">[${time}]</span> ${escapeHtml(message)}`;
    
    terminal.appendChild(line);
    terminal.scrollTop = terminal.scrollHeight;
}

async function fetchResults(search = "") {
    try {
        let url = "/api/results?limit=15";
        if (search) {
            url += `&search=${encodeURIComponent(search)}`;
        }
        
        const resp = await fetch(url);
        const data = await resp.json();
        const tbody = document.getElementById("results-tbody");
        tbody.innerHTML = "";
        
        if (!data.results || data.results.length === 0) {
            tbody.innerHTML = `<tr><td colspan="4" class="table-empty">No crawled pages matching the query.</td></tr>`;
            return;
        }
        
        data.results.forEach(row => {
            const tr = document.createElement("tr");
            
            const timeStr = new Date(row.crawled_at).toLocaleTimeString([], {hour: '2-digit', minute:'2-digit'});
            
            tr.innerHTML = `
                <td><a href="${row.url}" target="_blank">${escapeHtml(row.url)}</a></td>
                <td title="${escapeHtml(row.title || 'No Title')}">${escapeHtml(row.title || 'Untitled')}</td>
                <td title="${escapeHtml(row.meta_description || 'No meta description')}">${escapeHtml(row.meta_description || 'N/A')}</td>
                <td>${timeStr}</td>
            `;
            tbody.appendChild(tr);
        });
    } catch (err) {
        console.error("Failed to fetch results:", err);
    }
}

function setupEventListeners() {
    document.getElementById("crawl-form").addEventListener("submit", async (e) => {
        e.preventDefault();
        const seedsInput = document.getElementById("seeds").value;
        const seeds = seedsInput.split("\n").map(s => s.trim()).filter(s => s);
        
        const name = document.getElementById("job-name").value;
        const maxDepth = parseInt(document.getElementById("max-depth").value);
        const maxPages = parseInt(document.getElementById("max-pages").value);
        
        try {
            appendLogLine(new Date().toLocaleTimeString(), "INFO", "Sending crawl request to API...");
            const resp = await fetch("/api/crawl", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ seeds, name, max_depth: maxDepth, max_pages: maxPages })
            });
            
            if (!resp.ok) {
                const errorData = await resp.json();
                throw new Error(errorData.detail || "Server failed to launch crawl");
            }
            
            const data = await resp.json();
            appendLogLine(new Date().toLocaleTimeString(), "INFO", `Crawl queued. Job ID: ${data.job_id}`);
        } catch (err) {
            appendLogLine(new Date().toLocaleTimeString(), "ERROR", err.message);
        }
    });

    document.getElementById("btn-stop").addEventListener("click", async () => {
        if (!activeJobId) return;
        try {
            const resp = await fetch("/api/stop", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ job_id: activeJobId })
            });
            if (resp.ok) {
                appendLogLine(new Date().toLocaleTimeString(), "WARNING", "Halt signal dispatched. Workers shutting down job...");
            }
        } catch (err) {
            console.error("Stop error:", err);
        }
    });

    let searchTimeout = null;
    document.getElementById("search-input").addEventListener("input", (e) => {
        clearTimeout(searchTimeout);
        searchTimeout = setTimeout(() => {
            fetchResults(e.target.value);
        }, 300);
    });

    document.getElementById("btn-clear-logs").addEventListener("click", () => {
        document.getElementById("log-terminal").innerHTML = "";
    });

    document.getElementById("chat-form").addEventListener("submit", async (e) => {
        e.preventDefault();
        const input = document.getElementById("chat-input");
        const question = input.value.trim();
        if (!question) return;
        
        input.value = "";
        appendChatMessage("user", question);
        
        const viewport = document.getElementById("chat-viewport");
        const loadDiv = document.createElement("div");
        loadDiv.className = "chat-message bot-message loading-message";
        loadDiv.textContent = "AI is scanning pages and formulating answer...";
        viewport.appendChild(loadDiv);
        viewport.scrollTop = viewport.scrollHeight;
        
        try {
            const resp = await fetch("/api/query", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ question })
            });
            
            viewport.removeChild(loadDiv);
            
            if (!resp.ok) throw new Error("RAG Server Error");
            const data = await resp.json();
            
            appendChatMessage("bot", data.answer, data.sources);
        } catch (err) {
            viewport.removeChild(loadDiv);
            appendChatMessage("bot", "Oops, I failed to connect to the Web Intelligence pipeline. Ensure the API server is active and Gemini API keys are configured.");
        }
    });
}

function appendChatMessage(sender, text, sources = []) {
    const viewport = document.getElementById("chat-viewport");
    const container = document.createElement("div");
    container.className = `chat-message ${sender}-message`;
    
    let contentHtml = `<div class="message-content">${escapeHtml(text).replace(/\n/g, "<br>")}</div>`;
    
    if (sources && sources.length > 0) {
        contentHtml += `<div class="message-sources"><strong>Sources:</strong>`;
        sources.forEach(src => {
            contentHtml += ` <a class="source-item" href="${src.url}" target="_blank">${escapeHtml(src.title)} (${src.score})</a>`;
        });
        contentHtml += `</div>`;
    }
    
    container.innerHTML = contentHtml;
    viewport.appendChild(container);
    viewport.scrollTop = viewport.scrollHeight;
}

function escapeHtml(str) {
    if (!str) return "";
    return str
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#039;");
}