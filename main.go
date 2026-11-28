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
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Task struct {
	ID           string `json:"id"`
	GoalID       string `json:"goal_id,omitempty"`
	StepOrder    int    `json:"step_order"`
	Attempts     int    `json:"attempts"`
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
	MaxTokens       int           `json:"max_tokens,omitempty"`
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

type PlannedStep struct {
	StepOrder int    `json:"step_order"`
	Title     string `json:"title"`
	Prompt    string `json:"prompt"`
}

const groqModel = "qwen/qwen3.8-27b"

const indexPage = `<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>محرك الأهداف وHITL</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 820px; margin: 24px auto; padding: 0 14px; background: #0f172a; color: #f8fafc; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 14px; margin-bottom: 14px; }
    input, textarea { width: 100%; box-sizing: border-box; margin: 6px 0 10px; padding: 9px; border-radius: 7px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; }
    button { padding: 8px 14px; border: 0; border-radius: 7px; cursor: pointer; font-weight: 600; margin-left: 6px; margin-top: 4px; }
    .plan { background: #7c3aed; color: #fff; }
    .gen { background: #2563eb; color: #fff; }
    .next { background: #0891b2; color: #fff; }
    .ok { background: #16a34a; color: #fff; }
    .no { background: #dc2626; color: #fff; }
    .meta { font-size: 13px; color: #94a3b8; margin-bottom: 6px; }
    pre { white-space: pre-wrap; background: #0f172a; padding: 10px; border-radius: 7px; }
  </style>
</head>
<body>
  <h2>محرك الأهداف والتغذية الراجعة البشرية (Goal Engine + HITL)</h2>

  <div class="card">
    <h3>تفكيك هدف عام إلى خطوات متسلسلة (/goals/plan)</h3>
    <input id="goalId" placeholder="معرف الهدف مثل: goal-1" />
    <textarea id="goalText" rows="2" placeholder="اكتب الهدف العام هنا ليُقسّم إلى خطوات..."></textarea>
    <button class="plan" onclick="planGoal()">تفكيك الهدف وحفظ الخطوات</button>
    <span id="goalMsg"></span>
  </div>

  <div class="card">
    <h3>توليد مهمة فردية مباشرة عبر qwen/qwen3.8-27b</h3>
    <input id="taskId" placeholder="معرف المهمة مثل: task-1" />
    <textarea id="taskPrompt" rows="2" placeholder="اكتب المطلوب هنا..."></textarea>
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
      data.forEach(function(t, idx) {
        var div = document.createElement("div");
        div.className = "card";
        var respText = t.response ? escapeHtml(t.response) : "بانتظار التوليد...";
        var fbVal = escapeHtml(t.user_feedback || "");
        var safeId = escapeHtml(t.id);
        var goalInfo = t.goal_id ? " | الهدف: <b>" + escapeHtml(t.goal_id) + "</b>" : "";
        var stepInfo = " | خطوة: <b>" + (t.step_order || 1) + "</b> | محاولة: <b>" + (t.attempts || 1) + "</b>";

        var nextBtn = "";
        if (t.goal_id && idx + 1 < data.length && data[idx + 1].goal_id === t.goal_id) {
          var nextId = escapeHtml(data[idx + 1].id);
          nextBtn = '<button class="next" onclick="runTask(\'' + nextId + '\')">تنفيذ الخطوة التالية (' + nextId + ')</button>';
        }

        div.innerHTML =
          '<div class="meta">ID: <b>' + safeId + '</b>' + goalInfo + stepInfo + ' | الحالة: <b>' + escapeHtml(t.status) + '</b></div>' +
          '<div><b>المهمة:</b> ' + escapeHtml(t.prompt) + '</div>' +
          '<pre>' + respText + '</pre>' +
          '<input id="fb-' + safeId + '" value="' + fbVal + '" placeholder="ملاحظتك البشرية..." />' +
          '<button class="ok" onclick="decide(\'' + safeId + '\', true)">اعتماد</button>' +
          '<button class="gen" onclick="runTask(\'' + safeId + '\')">تنفيذ / إعادة توليد</button>' +
          nextBtn +
          '<button class="no" onclick="decide(\'' + safeId + '\', false)">رفض وتحسين تلقائي</button>';
        box.appendChild(div);
      });
    }

    async function planGoal() {
      var goalId = document.getElementById("goalId").value.trim();
      var goal = document.getElementById("goalText").value.trim();
      var msg = document.getElementById("goalMsg");
      if (!goalId || !goal) { msg.textContent = "أدخل معرف الهدف والهدف أولاً."; return; }
      msg.textContent = "جاري تفكيك الهدف...";
      var res = await fetch(base + "/goals/plan", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ goal_id: goalId, goal: goal })
      });
      if (!res.ok) { msg.textContent = "تعذر التفكيك: " + await res.text(); return; }
      msg.textContent = "تم إنشاء الخطوات!";
      document.getElementById("goalText").value = "";
      loadTasks();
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
        body: JSON.stringify({ id: id, prompt: prompt, step_order: 1 })
      });
      if (!res.ok) { msg.textContent = "تعذر التوليد: " + await res.text(); return; }
      msg.textContent = "تم الحفظ!";
      document.getElementById("taskPrompt").value = "";
      loadTasks();
    }

    async function runTask(id) {
      var msg = document.getElementById("msg");
      msg.textContent = "جاري تنفيذ المهمة " + id + "...";
      var res = await fetch(base + "/tasks/generate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: id })
      });
      if (!res.ok) { msg.textContent = "خطأ: " + await res.text(); return; }
      msg.textContent = "اكتمل التوليد!";
      loadTasks();
    }

    async function decide(id, approved) {
      var feedback = document.getElementById("fb-" + id).value;
      var msg = document.getElementById("msg");
      msg.textContent = approved ? "جاري الاعتماد..." : "جاري الرفض وإعادة التوليد بناءً على ملاحظتك...";
      var res = await fetch(base + "/tasks/approve", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: id, approved: approved, feedback: feedback })
      });
      if (!res.ok) { msg.textContent = "خطأ: " + await res.text(); return; }
      msg.textContent = approved ? "تم الاعتماد!" : "تم التحديث وإعادة التوليد!";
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

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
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
			goal_id TEXT NOT NULL DEFAULT '',
			step_order INT NOT NULL DEFAULT 1,
			attempts INT NOT NULL DEFAULT 1,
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

	_, _ = pool.Exec(ctx, `
		ALTER TABLE tasks
			ADD COLUMN IF NOT EXISTS goal_id TEXT NOT NULL DEFAULT '',
			ADD COLUMN IF NOT EXISTS step_order INT NOT NULL DEFAULT 1,
			ADD COLUMN IF NOT EXISTS attempts INT NOT NULL DEFAULT 1
	`)

	db = pool
	return nil
}

func truncateRunes(s string, max int) string {
	s = strings.TrimSpace(s)
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return string(runes[:max]) + "..."
}

func callGroqChat(ctx context.Context, systemPrompt, userPrompt string, maxTokens int) (string, error) {
	apiKey := os.Getenv("GROQ_API_KEY")
	if apiKey == "" {
		return "", fmt.Errorf("GROQ_API_KEY is not set")
	}

	if maxTokens <= 0 || maxTokens > 260 {
		maxTokens = 240
	}

	reqBody := GroqChatRequest{
		Model:           groqModel,
		ReasoningFormat: "hidden",
		MaxTokens:       maxTokens,
		Temperature:     0.3,
		Messages: []GroqMessage{
			{Role: "system", Content: systemPrompt + " أجب بإيجاز شديد في نقاط قصيرة جداً دون حشو أو جداول."},
			{Role: "user", Content: userPrompt},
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

	client := &http.Client{Timeout: 85 * time.Second}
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

func buildGoalContext(ctx context.Context, goalID string, currentStep int) string {
	if db == nil || strings.TrimSpace(goalID) == "" {
		return ""
	}

	rows, err := db.Query(ctx, `
		SELECT step_order, response
		FROM tasks
		WHERE goal_id = $1 AND step_order < $2 AND status = 'approved' AND response <> ''
		ORDER BY step_order DESC
		LIMIT 1
	`, goalID, currentStep)
	if err != nil {
		return ""
	}
	defer rows.Close()

	var items []string
	for rows.Next() {
		var order int
		var stepResponse string
		if err := rows.Scan(&order, &stepResponse); err != nil {
			continue
		}
		items = append(items, fmt.Sprintf("- خطوة %d: %s", order, truncateRunes(stepResponse, 140)))
	}
	return strings.Join(items, "\n")
}

func extractJSONArray(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "```json")
	s = strings.TrimPrefix(s, "```")
	s = strings.TrimSuffix(s, "```")
	s = strings.TrimSpace(s)

	start := strings.Index(s, "[")
	end := strings.LastIndex(s, "]")
	if start != -1 && end != -1 && end >= start {
		return s[start : end+1]
	}
	return s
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
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()

	dbReady := false
	count := 0
	if db != nil && db.Ping(ctx) == nil {
		dbReady = true
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&count)
	}

	resp := StatusResponse{
		Status:  "healthy",
		Message: "Go HITL Engine with Supabase & Groq Ready!",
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

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	if r.Method == http.MethodGet {
		rows, err := db.Query(ctx, `
			SELECT id, goal_id, step_order, attempts, prompt, response, status, user_feedback
			FROM tasks
			ORDER BY goal_id DESC, step_order ASC, id ASC
		`)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		list := []Task{}
		for rows.Next() {
			var t Task
			if err := rows.Scan(&t.ID, &t.GoalID, &t.StepOrder, &t.Attempts, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback); err != nil {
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

func planGoalHandler(w http.ResponseWriter, r *http.Request) {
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
		GoalID string `json:"goal_id"`
		Goal   string `json:"goal"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.GoalID == "" || req.Goal == "" {
		http.Error(w, "goal_id and goal are required", http.StatusBadRequest)
		return
	}

	planCtx, planCancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer planCancel()

	sysPrompt := "قسّم الهدف إلى 3 خطوات قصيرة جداً. أعد JSON فقط: [{\"step_order\":1,\"title\":\"...\",\"prompt\":\"...\"}] واجعل كل prompt أقل من 12 كلمة."
	rawPlan, err := callGroqChat(planCtx, sysPrompt, "الهدف: "+truncateRunes(req.Goal, 180), 220)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	var steps []PlannedStep
	if err := json.Unmarshal([]byte(extractJSONArray(rawPlan)), &steps); err != nil || len(steps) == 0 {
		steps = []PlannedStep{
			{StepOrder: 1, Title: "تنفيذ الهدف", Prompt: truncateRunes(req.Goal, 140)},
		}
	}
	if len(steps) > 3 {
		steps = steps[:3]
	}

	dbCtx, dbCancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer dbCancel()

	created := []Task{}
	for i, s := range steps {
		order := s.StepOrder
		if order <= 0 {
			order = i + 1
		}
		taskID := fmt.Sprintf("%s-step-%d", req.GoalID, order)
		taskPrompt := truncateRunes(s.Prompt, 160)
		if s.Title != "" && !strings.Contains(taskPrompt, s.Title) {
			taskPrompt = truncateRunes(s.Title+": "+taskPrompt, 180)
		}

		t := Task{
			ID:        taskID,
			GoalID:    req.GoalID,
			StepOrder: order,
			Attempts:  1,
			Prompt:    taskPrompt,
			Response:  "",
			Status:    "pending",
		}

		_, err := db.Exec(dbCtx, `
			INSERT INTO tasks (id, goal_id, step_order, attempts, prompt, response, status, user_feedback)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (id) DO UPDATE
			SET goal_id = EXCLUDED.goal_id, step_order = EXCLUDED.step_order, prompt = EXCLUDED.prompt, status = 'pending'
		`, t.ID, t.GoalID, t.StepOrder, t.Attempts, t.Prompt, t.Response, t.Status, t.UserFeedback)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		created = append(created, t)
	}

	json.NewEncoder(w).Encode(created)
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
	if t.ID == "" {
		http.Error(w, "id is required", http.StatusBadRequest)
		return
	}

	dbCtx, dbCancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer dbCancel()

	if t.Prompt == "" {
		err := db.QueryRow(dbCtx, `
			SELECT goal_id, step_order, attempts, prompt, user_feedback
			FROM tasks WHERE id = $1
		`, t.ID).Scan(&t.GoalID, &t.StepOrder, &t.Attempts, &t.Prompt, &t.UserFeedback)
		if err != nil {
			http.Error(w, "prompt is required for new task", http.StatusBadRequest)
			return
		}
	}

	if t.StepOrder <= 0 {
		t.StepOrder = 1
	}
	if t.Attempts <= 0 {
		t.Attempts = 1
	}

	priorContext := buildGoalContext(dbCtx, t.GoalID, t.StepOrder)
	finalPrompt := t.Prompt
	if priorContext != "" {
		finalPrompt = fmt.Sprintf("سياق سابق:\n%s\n\nالمهمة:\n%s", priorContext, t.Prompt)
	}

	genCtx, genCancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer genCancel()

	aiReply, err := callGroqChat(genCtx, "نفّذ المهمة في 3 نقاط قصيرة ومباشرة فقط.", finalPrompt, 240)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	t.Response = aiReply
	t.Status = "pending"

	_, err = db.Exec(dbCtx, `
		INSERT INTO tasks (id, goal_id, step_order, attempts, prompt, response, status, user_feedback)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (id) DO UPDATE
		SET goal_id = EXCLUDED.goal_id, step_order = EXCLUDED.step_order, attempts = EXCLUDED.attempts,
		    prompt = EXCLUDED.prompt, response = EXCLUDED.response, status = EXCLUDED.status, user_feedback = EXCLUDED.user_feedback
	`, t.ID, t.GoalID, t.StepOrder, t.Attempts, t.Prompt, t.Response, t.Status, t.UserFeedback)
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

	tasksMu.Lock()
	defer tasksMu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 95*time.Second)
	defer cancel()

	var current Task
	err := db.QueryRow(ctx, `
		SELECT id, goal_id, step_order, attempts, prompt, response, status, user_feedback
		FROM tasks WHERE id = $1
	`, req.ID).Scan(&current.ID, &current.GoalID, &current.StepOrder, &current.Attempts, &current.Prompt, &current.Response, &current.Status, &current.UserFeedback)
	if err != nil {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	if req.Approved {
		_, err = db.Exec(ctx, `
			UPDATE tasks SET status = 'approved', user_feedback = $1 WHERE id = $2
		`, req.Feedback, req.ID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		current.Status = "approved"
		current.UserFeedback = req.Feedback
		json.NewEncoder(w).Encode(current)
		return
	}

	priorContext := buildGoalContext(ctx, current.GoalID, current.StepOrder)
	contextBlock := ""
	if priorContext != "" {
		contextBlock = "سياق سابق:\n" + priorContext + "\n\n"
	}

	refinePrompt := fmt.Sprintf(
		"%sالمهمة: %s\nالرد المرفوض: %s\nالملاحظة: %s\nأعد التنفيذ في 3 نقاط قصيرة تعالج الملاحظة.",
		contextBlock,
		current.Prompt,
		truncateRunes(current.Response, 160),
		truncateRunes(req.Feedback, 140),
	)
	newReply, err := callGroqChat(ctx, "حسّن الرد بإيجاز شديد وفق الملاحظة.", refinePrompt, 240)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	newAttempts := current.Attempts + 1
	if newAttempts <= 0 {
		newAttempts = 2
	}

	_, err = db.Exec(ctx, `
		UPDATE tasks
		SET response = $1, status = 'pending', user_feedback = $2, attempts = $3
		WHERE id = $4
	`, newReply, req.Feedback, newAttempts, req.ID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	current.Response = newReply
	current.Status = "pending"
	current.UserFeedback = req.Feedback
	current.Attempts = newAttempts
	json.NewEncoder(w).Encode(current)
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
	http.HandleFunc("/goals/plan", planGoalHandler)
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
