package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Task struct {
	ID           string `json:"id"`
	Prompt       string `json:"prompt"`
	Response     string `json:"response,omitempty"`
	Status       string `json:"status"`
	UserFeedback string `json:"user_feedback,omitempty"`
}

type StatusResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	DBReady bool   `json:"db_ready"`
	HasGroq bool   `json:"has_groq"`
	Model   string `json:"model"`
	Tasks   int    `json:"tasks_count"`
}

type GroqMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type GroqChatRequest struct {
	Model           string        `json:"model"`
	Messages        []GroqMessage `json:"messages"`
	Temperature     float64       `json:"temperature,omitempty"`
	ReasoningFormat string        `json:"reasoning_format,omitempty"`
}

type GroqChatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

const groqModel = "qwen/qwen3.8-27b"

const indexPage = `<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>لوحة HITL المترابطة</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 760px; margin: 24px auto; padding: 0 14px; background: #0f172a; color: #f8fafc; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 14px; margin-bottom: 14px; }
    input, textarea { width: 100%; box-sizing: border-box; margin: 6px 0 10px; padding: 9px; border-radius: 7px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; }
    button { padding: 8px 14px; border: 0; border-radius: 7px; cursor: pointer; font-weight: 600; margin-left: 6px; }
    .gen { background: #2563eb; color: #fff; }
    .ok { background: #16a34a; color: #fff; }
    .no { background: #dc2626; color: #fff; }
    .meta { font-size: 13px; color: #94a3b8; margin-bottom: 6px; }
    pre { white-space: pre-wrap; background: #0f172a; padding: 10px; border-radius: 7px; }
  </style>
</head>
<body>
  <h2>نظام المهام والتغذية الراجعة البشرية (HITL)</h2>

  <div class="card">
    <h3>توليد مهمة جديدة عبر qwen/qwen3.8-27b</h3>
    <input id="taskId" placeholder="معرف المهمة مثل: task-1" />
    <textarea id="taskPrompt" rows="3" placeholder="اكتب المطلوب هنا..."></textarea>
    <button class="gen" onclick="generateTask()">توليد وحفظ</button>
    <span id="msg"></span>
  </div>

  <div id="tasksList"></div>

  <script>
    var base = window.location.origin;

    function escapeHtml(str) {
      return String(str || "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
    }

    async function loadTasks() {
      var res = await fetch(base + "/tasks");
      var data = await res.json();
      var box = document.getElementById("tasksList");
      box.innerHTML = "";
      data.forEach(function(t) {
        var div = document.createElement("div");
        div.className = "card";
        var respText = t.response ? escapeHtml(t.response) : "لا يوجد رد بعد";
        var fbVal = escapeHtml(t.user_feedback || "");
        var safeId = escapeHtml(t.id);
        div.innerHTML =
          '<div class="meta">ID: <b>' + safeId + '</b> | الحالة: <b>' + escapeHtml(t.status) + '</b></div>' +
          '<div><b>الطلب:</b> ' + escapeHtml(t.prompt) + '</div>' +
          '<pre>' + respText + '</pre>' +
          '<input id="fb-' + safeId + '" value="' + fbVal + '" placeholder="ملاحظتك البشرية..." />' +
          '<button class="ok" onclick="decide(\'' + safeId + '\', true)">اعتماد</button>' +
          '<button class="no" onclick="decide(\'' + safeId + '\', false)">رفض</button>';
        box.appendChild(div);
      });
    }

    async function generateTask() {
      var id = document.getElementById("taskId").value.trim();
      var prompt = document.getElementById("taskPrompt").value.trim();
      var msg = document.getElementById("msg");
      if (!id || !prompt) { msg.textContent = "أدخل المعرف والطلب أولاً."; return; }
      msg.textContent = "جاري التوليد...";
      var res = await fetch(base + "/tasks/generate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: id, prompt: prompt })
      });
      if (!res.ok) { msg.textContent = "تعذر التوليد: " + await res.text(); return; }
      msg.textContent = "تم الحفظ!";
      document.getElementById("taskPrompt").value = "";
      loadTasks();
    }

    async function decide(id, approved) {
      var feedback = document.getElementById("fb-" + id).value;
      await fetch(base + "/tasks/approve", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: id, approved: approved, feedback: feedback })
      });
      loadTasks();
    }

    loadTasks();
  </script>
</body>
</html>`

var (
	db      *pgxpool.Pool
	tasksMu sync.Mutex
)

func initDB() error {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return fmt.Errorf("DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return err
	}

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS tasks (
			id TEXT PRIMARY KEY,
			prompt TEXT NOT NULL,
			response TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'pending',
			user_feedback TEXT NOT NULL DEFAULT ''
		)
	`)
	if err != nil {
		pool.Close()
		return err
	}

	db = pool
	return nil
}

func callGroqQwen(ctx context.Context, prompt string) (string, error) {
	apiKey := os.Getenv("GROQ_API_KEY")
	if apiKey == "" {
		return "", fmt.Errorf("GROQ_API_KEY is not set")
	}

	reqBody := GroqChatRequest{
		Model:           groqModel,
		ReasoningFormat: "hidden",
		Temperature:     0.7,
		Messages: []GroqMessage{
			{Role: "system", Content: "أنت مساعد هندسي دقيق وتجيب بوضوح واختصار."},
			{Role: "user", Content: prompt},
		},
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return "", err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.groq.com/openai/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("Authorization", "Bearer "+apiKey)
	httpReq.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 45 * time.Second}
	resp, err := client.Do(httpReq)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("groq error (%d): %s", resp.StatusCode, string(bodyBytes))
	}

	var out GroqChatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if len(out.Choices) == 0 {
		return "", fmt.Errorf("empty response from groq")
	}
	return out.Choices[0].Message.Content, nil
}

func homeHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(indexPage))
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	dbReady := false
	count := 0
	if db != nil && db.Ping(ctx) == nil {
		dbReady = true
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&count)
	}

	resp := StatusResponse{
		Status:  "healthy",
		Message: "Go HITL Backend with Supabase & Groq Ready!",
		DBReady: dbReady,
		HasGroq: os.Getenv("GROQ_API_KEY") != "",
		Model:   groqModel,
		Tasks:   count,
	}
	json.NewEncoder(w).Encode(resp)
}

func taskHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if r.Method == http.MethodPost {
		var t Task
		if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if t.ID == "" {
			http.Error(w, "id is required", http.StatusBadRequest)
			return
		}
		t.Status = "pending"

		_, err := db.Exec(ctx, `
			INSERT INTO tasks (id, prompt, response, status, user_feedback)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (id) DO UPDATE
			SET prompt = EXCLUDED.prompt, response = EXCLUDED.response, status = EXCLUDED.status, user_feedback = EXCLUDED.user_feedback
		`, t.ID, t.Prompt, t.Response, t.Status, t.UserFeedback)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(t)
		return
	}

	if r.Method == http.MethodGet {
		rows, err := db.Query(ctx, `SELECT id, prompt, response, status, user_feedback FROM tasks`)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		list := []Task{}
		for rows.Next() {
			var t Task
			if err := rows.Scan(&t.ID, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			list = append(list, t)
		}
		json.NewEncoder(w).Encode(list)
		return
	}

	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}

func generateTaskHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	var t Task
	if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if t.ID == "" || t.Prompt == "" {
		http.Error(w, "id and prompt are required", http.StatusBadRequest)
		return
	}

	genCtx, genCancel := context.WithTimeout(r.Context(), 50*time.Second)
	defer genCancel()

	aiReply, err := callGroqQwen(genCtx, t.Prompt)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	t.Response = aiReply
	t.Status = "pending"

	dbCtx, dbCancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer dbCancel()

	_, err = db.Exec(dbCtx, `
		INSERT INTO tasks (id, prompt, response, status, user_feedback)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (id) DO UPDATE
		SET prompt = EXCLUDED.prompt, response = EXCLUDED.response, status = EXCLUDED.status, user_feedback = EXCLUDED.user_feedback
	`, t.ID, t.Prompt, t.Response, t.Status, t.UserFeedback)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	json.NewEncoder(w).Encode(t)
}

func approveHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	var req struct {
		ID       string `json:"id"`
		Approved bool   `json:"approved"`
		Feedback string `json:"feedback"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	status := "rejected"
	if req.Approved {
		status = "approved"
	}

	tasksMu.Lock()
	defer tasksMu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	cmdTag, err := db.Exec(ctx, `
		UPDATE tasks SET status = $1, user_feedback = $2 WHERE id = $3
	`, status, req.Feedback, req.ID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if cmdTag.RowsAffected() == 0 {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	var updated Task
	err = db.QueryRow(ctx, `SELECT id, prompt, response, status, user_feedback FROM tasks WHERE id = $1`, req.ID).
		Scan(&updated.ID, &updated.Prompt, &updated.Response, &updated.Status, &updated.UserFeedback)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(updated)
}

func main() {
	if err := initDB(); err != nil {
		log.Printf("DB warning: %v", err)
	} else {
		defer db.Close()
	}

	http.HandleFunc("/", homeHandler)
	http.HandleFunc("/status", statusHandler)
	http.HandleFunc("/tasks", taskHandler)
	http.HandleFunc("/tasks/generate", generateTaskHandler)
	http.HandleFunc("/tasks/approve", approveHandler)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}
	fmt.Printf("Starting Go HITL Server on port %s...\n", port)
	if err := http.ListenAndServe("0.0.0.0:"+port, nil); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
