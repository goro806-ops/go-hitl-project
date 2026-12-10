package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Task struct {
	ID           string `json:"id"`
	GoalID       string `json:"goal_id,omitempty"`
	StepOrder    int    `json:"step_order"`
	DependsOn    string `json:"depends_on,omitempty"`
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

const indexPage = `<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>محرك الأهداف وHITL</title><style>
body{font-family:system-ui,sans-serif;max-width:900px;margin:24px auto;padding:0 14px;background:#0f172a;color:#f8fafc}.card{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:16px;margin-bottom:14px}input,textarea{width:100%;box-sizing:border-box;margin:6px 0 10px;padding:10px;border-radius:7px;border:1px solid #475569;background:#0f172a;color:#f8fafc}button{padding:9px 14px;border:0;border-radius:7px;cursor:pointer;font-weight:600;margin:4px 4px 0 0}.plan{background:#7c3aed;color:#fff}.gen{background:#2563eb;color:#fff}.next{background:#0891b2;color:#fff}.ok{background:#16a34a;color:#fff}.no{background:#dc2626;color:#fff}.meta{font-size:13px;color:#94a3b8;margin-bottom:8px}pre{white-space:pre-wrap;background:#0f172a;padding:12px;border-radius:7px;line-height:1.55}.locked{opacity:.65}.notice{color:#fbbf24}
</style></head><body><h2>محرك الأهداف والتغذية الراجعة البشرية</h2><div class="card"><h3>تفكيك هدف عام إلى خطة تنفيذ</h3><input id="goalId" placeholder="معرف الهدف مثل: goal-1"><textarea id="goalText" rows="3" placeholder="اكتب الهدف العام هنا ليُقسّم إلى خطوات..."></textarea><button class="plan" onclick="planGoal()">تفكيك الهدف وحفظ الخطوات</button><span id="goalMsg"></span></div><div class="card"><h3>مهمة مستقلة</h3><input id="taskId" placeholder="معرف المهمة مثل: task-1"><textarea id="taskPrompt" rows="2" placeholder="اكتب المطلوب هنا..."></textarea><button class="gen" onclick="generateTask()">توليد وحفظ</button><span id="msg"></span></div><div id="tasksList"></div><script>
const $=id=>document.getElementById(id); const esc=s=>String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');
async function loadTasks(){const r=await fetch('/tasks');if(!r.ok){$('tasksList').innerHTML='<div class="card notice">تعذر تحميل المهام: '+esc(await r.text())+'</div>';return}const data=await r.json();$('tasksList').innerHTML='';data.forEach(t=>{const locked=t.depends_on&&t.status==='queued';const d=document.createElement('div');d.className='card '+(locked?'locked':'');d.innerHTML='<div class="meta">ID: <b>'+esc(t.id)+'</b> | الهدف: <b>'+esc(t.goal_id||'مستقلة')+'</b> | خطوة: <b>'+t.step_order+'</b> | السابقة: <b>'+esc(t.depends_on||'لا يوجد')+'</b> | المحاولات: <b>'+t.attempts+'</b> | الحالة: <b>'+esc(t.status)+'</b></div><div><b>المهمة:</b> '+esc(t.prompt)+'</div><pre>'+(t.response?esc(t.response):'لم تُنفذ بعد')+'</pre><input id="fb-'+esc(t.id)+'" placeholder="ملاحظتك البشرية..." value="'+esc(t.user_feedback||'')+'">'+(locked?'<div class="notice">تُفتح هذه الخطوة بعد اعتماد السابقة.</div>':'<button class="gen" onclick="runTask(\''+esc(t.id)+'\')">تنفيذ / إعادة توليد</button><button class="ok" onclick="decide(\''+esc(t.id)+'\',true)">اعتماد</button><button class="no" onclick="decide(\''+esc(t.id)+'\',false)">رفض وتحسين تلقائي</button>');$('tasksList').appendChild(d)})}
async function planGoal(){const id=$('goalId').value.trim(),goal=$('goalText').value.trim();if(!id||!goal){$('goalMsg').textContent=' أدخل المعرف والهدف أولاً.';return}$('goalMsg').textContent=' جاري التخطيط...';const r=await fetch('/goals/plan',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({goal_id:id,goal})});$('goalMsg').textContent=r.ok?' تم إنشاء خطة مرتبة.':' خطأ: '+await r.text();if(r.ok){$('goalText').value='';loadTasks()}}
async function generateTask(){const id=$('taskId').value.trim(),prompt=$('taskPrompt').value.trim();if(!id||!prompt){$('msg').textContent=' أدخل المعرف والطلب أولاً.';return}$('msg').textContent=' جاري التنفيذ...';const r=await fetch('/tasks/generate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id,prompt,step_order:1})});$('msg').textContent=r.ok?' تم الحفظ.':' خطأ: '+await r.text();if(r.ok){$('taskPrompt').value='';loadTasks()}}
async function runTask(id){$('msg').textContent=' جاري التنفيذ...';const r=await fetch('/tasks/generate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id})});$('msg').textContent=r.ok?' اكتمل التنفيذ.':' خطأ: '+await r.text();loadTasks()}
async function decide(id,approved){const feedback=$('fb-'+id).value;$('msg').textContent=approved?' جاري الاعتماد...':' جاري التحسين التلقائي...';const r=await fetch('/tasks/approve',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id,approved,feedback})});$('msg').textContent=r.ok?(approved?' تم اعتماد الخطوة.':' تم توليد محاولة محسنة.'):' خطأ: '+await r.text();loadTasks()}
loadTasks();setInterval(loadTasks,30000);</script></body></html>`

var (
	db      *pgxpool.Pool
	tasksMu sync.Mutex
)

func initDB() error {
	url := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if url == "" {
		return errors.New("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return err
	}
	_, err = pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,goal_id TEXT NOT NULL DEFAULT '',step_order INT NOT NULL DEFAULT 1,depends_on TEXT NOT NULL DEFAULT '',attempts INT NOT NULL DEFAULT 1,prompt TEXT NOT NULL,response TEXT NOT NULL DEFAULT '',status TEXT NOT NULL DEFAULT 'queued',user_feedback TEXT NOT NULL DEFAULT '')`)
	if err != nil {
		pool.Close()
		return err
	}
	for _, q := range []string{`ALTER TABLE tasks ADD COLUMN IF NOT EXISTS goal_id TEXT NOT NULL DEFAULT ''`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS step_order INT NOT NULL DEFAULT 1`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS depends_on TEXT NOT NULL DEFAULT ''`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS attempts INT NOT NULL DEFAULT 1`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS user_feedback TEXT NOT NULL DEFAULT ''`, `CREATE TABLE IF NOT EXISTS task_events(id BIGSERIAL PRIMARY KEY,task_id TEXT NOT NULL,attempt INT NOT NULL,status TEXT NOT NULL,response TEXT NOT NULL DEFAULT '',feedback TEXT NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`} {
		if _, e := pool.Exec(ctx, q); e != nil {
			pool.Close()
			return e
		}
	}
	db = pool
	return nil
}
func truncate(s string, n int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= n {
		return string(r)
	}
	return string(r[:n]) + "..."
}
func callGroq(ctx context.Context, system, user string, max int) (string, error) {
	key := os.Getenv("GROQ_API_KEY")
	if key == "" {
		return "", errors.New("GROQ_API_KEY is not set")
	}
	if max <= 0 || max > 800 {
		max = 500
	}
	body, _ := json.Marshal(GroqChatRequest{Model: groqModel, MaxTokens: max, Temperature: .25, ReasoningFormat: "hidden", Messages: []GroqMessage{{Role: "system", Content: system}, {Role: "user", Content: user}}})
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.groq.com/openai/v1/chat/completions", bytes.NewReader(body))
	if e != nil {
		return "", e
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, e := (&http.Client{Timeout: 90 * time.Second}).Do(req)
	if e != nil {
		return "", e
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("groq error (%d): %s", resp.StatusCode, truncate(string(b), 500))
	}
	var out GroqChatResponse
	if e = json.NewDecoder(resp.Body).Decode(&out); e != nil {
		return "", e
	}
	if len(out.Choices) == 0 {
		return "", errors.New("empty response from groq")
	}
	return strings.TrimSpace(out.Choices[0].Message.Content), nil
}
func jsonArray(raw string) string {
	s := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(raw, "```json"), "```"))
	a, b := strings.Index(s, "["), strings.LastIndex(s, "]")
	if a >= 0 && b > a {
		return s[a : b+1]
	}
	return s
}
func buildContext(ctx context.Context, goal string, step int) string {
	if db == nil || goal == "" {
		return ""
	}
	rows, e := db.Query(ctx, `SELECT step_order,response FROM tasks WHERE goal_id=$1 AND step_order<$2 AND status='approved' AND response<>'' ORDER BY step_order ASC`, goal, step)
	if e != nil {
		return ""
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var n int
		var r string
		if rows.Scan(&n, &r) == nil {
			parts = append(parts, fmt.Sprintf("الخطوة %d:\n%s", n, truncate(r, 1200)))
		}
	}
	return strings.Join(parts, "\n\n")
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(v)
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
	ctx, c := context.WithTimeout(r.Context(), 5*time.Second)
	defer c()
	ready := db != nil && db.Ping(ctx) == nil
	count := 0
	if ready {
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&count)
	}
	writeJSON(w, StatusResponse{Status: "healthy", Message: "Goal Engine with Supabase and Groq", DBReady: ready, HasGroq: os.Getenv("GROQ_API_KEY") != "", Model: groqModel, Tasks: count})
}

func taskHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	rows, e := db.Query(ctx, `SELECT id,goal_id,step_order,depends_on,attempts,prompt,response,status,user_feedback FROM tasks ORDER BY goal_id ASC,step_order ASC,id ASC`)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		var t Task
		if e = rows.Scan(&t.ID, &t.GoalID, &t.StepOrder, &t.DependsOn, &t.Attempts, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback); e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		out = append(out, t)
	}
	writeJSON(w, out)
}

func planGoalHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	var req struct {
		GoalID string `json:"goal_id"`
		Goal   string `json:"goal"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || strings.TrimSpace(req.GoalID) == "" || strings.TrimSpace(req.Goal) == "" {
		http.Error(w, "goal_id and goal are required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 95*time.Second)
	defer c()
	raw, e := callGroq(ctx, "أنت مخطط هندسي. حوّل الهدف إلى 3 إلى 5 خطوات تنفيذية مرتبة. أعد JSON فقط بالمفاتيح step_order,title,prompt. اجعل الخطوات عملية ومتسلسلة.", "الهدف: "+truncate(req.Goal, 1000), 500)
	if e != nil {
		http.Error(w, e.Error(), 502)
		return
	}
	var steps []PlannedStep
	if json.Unmarshal([]byte(jsonArray(raw)), &steps) != nil || len(steps) == 0 {
		steps = []PlannedStep{{Title: "تحليل الهدف", Prompt: "حلل الهدف وحدد المتطلبات ومخرجات النجاح"}, {Title: "التنفيذ", Prompt: "نفذ الخطة وأنتج المخرج المطلوب"}, {Title: "التحقق", Prompt: "تحقق من المخرج وأصلح أي مشكلة"}}
	}
	sort.SliceStable(steps, func(i, j int) bool { return steps[i].StepOrder < steps[j].StepOrder })
	if len(steps) > 5 {
		steps = steps[:5]
	}
	tx, e := db.Begin(ctx)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer tx.Rollback(ctx)
	created := []Task{}
	for i, s := range steps {
		order := i + 1
		id := fmt.Sprintf("%s-step-%d", req.GoalID, order)
		dep := ""
		if order > 1 {
			dep = fmt.Sprintf("%s-step-%d", req.GoalID, order-1)
		}
		prompt := strings.TrimSpace(s.Prompt)
		if prompt == "" {
			prompt = strings.TrimSpace(s.Title)
		}
		_, e = tx.Exec(ctx, `INSERT INTO tasks(id,goal_id,step_order,depends_on,attempts,prompt,response,status,user_feedback) VALUES($1,$2,$3,$4,1,$5,'','queued','') ON CONFLICT(id) DO UPDATE SET goal_id=EXCLUDED.goal_id,step_order=EXCLUDED.step_order,depends_on=EXCLUDED.depends_on,prompt=EXCLUDED.prompt,response='',attempts=1,status='queued',user_feedback=''`, id, req.GoalID, order, dep, truncate(prompt, 1000))
		if e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		created = append(created, Task{ID: id, GoalID: req.GoalID, StepOrder: order, DependsOn: dep, Attempts: 1, Prompt: prompt, Status: "queued"})
	}
	if e = tx.Commit(ctx); e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	writeJSON(w, created)
}

func loadTask(ctx context.Context, id string) (Task, error) {
	var t Task
	e := db.QueryRow(ctx, `SELECT id,goal_id,step_order,depends_on,attempts,prompt,response,status,user_feedback FROM tasks WHERE id=$1`, id).Scan(&t.ID, &t.GoalID, &t.StepOrder, &t.DependsOn, &t.Attempts, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback)
	return t, e
}
func generateTaskHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	var req Task
	if json.NewDecoder(r.Body).Decode(&req) != nil || strings.TrimSpace(req.ID) == "" {
		http.Error(w, "id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 95*time.Second)
	defer c()
	tasksMu.Lock()
	defer tasksMu.Unlock()
	t, e := loadTask(ctx, req.ID)
	if e != nil {
		if req.Prompt == "" {
			http.Error(w, "task not found; prompt is required for a new task", 404)
			return
		}
		t = req
		t.Status = "queued"
		if t.StepOrder <= 0 {
			t.StepOrder = 1
		}
		if t.Attempts <= 0 {
			t.Attempts = 1
		}
	}
	if t.DependsOn != "" {
		var s string
		if e = db.QueryRow(ctx, `SELECT status FROM tasks WHERE id=$1`, t.DependsOn).Scan(&s); e != nil || s != "approved" {
			http.Error(w, "dependency is not approved", 409)
			return
		}
	}
	prior := buildContext(ctx, t.GoalID, t.StepOrder)
	_, _ = db.Exec(ctx, `UPDATE tasks SET status='running' WHERE id=$1`, t.ID)
	prompt := t.Prompt
	if prior != "" {
		prompt = "السياق المعتمد من الخطوات السابقة:\n" + prior + "\n\nالمهمة الحالية:\n" + prompt
	}
	reply, e := callGroq(ctx, "أنت منفذ داخل Goal Engine. نفذ المهمة بدقة وبشكل عملي. لا تدّع تنفيذ أفعال خارجية لم تنفذها. أعد مخرجا قابلا للمراجعة.", prompt, 650)
	if e != nil {
		_, _ = db.Exec(ctx, `UPDATE tasks SET status='failed' WHERE id=$1`, t.ID)
		http.Error(w, e.Error(), 502)
		return
	}
	_, e = db.Exec(ctx, `INSERT INTO tasks(id,goal_id,step_order,depends_on,attempts,prompt,response,status,user_feedback) VALUES($1,$2,$3,$4,$5,$6,$7,'pending',$8) ON CONFLICT(id) DO UPDATE SET response=EXCLUDED.response,status='pending',prompt=EXCLUDED.prompt,goal_id=EXCLUDED.goal_id,step_order=EXCLUDED.step_order,depends_on=EXCLUDED.depends_on`, t.ID, t.GoalID, t.StepOrder, t.DependsOn, t.Attempts, t.Prompt, reply, t.UserFeedback)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	_, _ = db.Exec(ctx, `INSERT INTO task_events(task_id,attempt,status,response) VALUES($1,$2,'pending',$3)`, t.ID, t.Attempts, reply)
	t.Response = reply
	t.Status = "pending"
	writeJSON(w, t)
}

func approveHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	var req struct {
		ID       string `json:"id"`
		Approved bool   `json:"approved"`
		Feedback string `json:"feedback"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.ID == "" {
		http.Error(w, "id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 95*time.Second)
	defer c()
	tasksMu.Lock()
	defer tasksMu.Unlock()
	t, e := loadTask(ctx, req.ID)
	if e != nil {
		http.Error(w, "Task not found", 404)
		return
	}
	if t.Response == "" {
		http.Error(w, "generate the task before review", 409)
		return
	}
	if req.Approved {
		_, e = db.Exec(ctx, `UPDATE tasks SET status='approved',user_feedback=$1 WHERE id=$2`, truncate(req.Feedback, 1000), t.ID)
		if e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		t.Status = "approved"
		t.UserFeedback = req.Feedback
		_, _ = db.Exec(ctx, `INSERT INTO task_events(task_id,attempt,status,response,feedback) VALUES($1,$2,'approved',$3,$4)`, t.ID, t.Attempts, t.Response, req.Feedback)
		writeJSON(w, t)
		return
	}
	feedback := strings.TrimSpace(req.Feedback)
	if feedback == "" {
		feedback = "حسّن الناتج وكن أكثر دقة والتزاما بالمهمة."
	}
	prior := buildContext(ctx, t.GoalID, t.StepOrder)
	refine := fmt.Sprintf("المهمة الأصلية:\n%s\n\nالرد المرفوض:\n%s\n\nملاحظة المراجع:\n%s\n\nالسياق السابق:\n%s", t.Prompt, truncate(t.Response, 3000), truncate(feedback, 1000), prior)
	_, _ = db.Exec(ctx, `UPDATE tasks SET status='running' WHERE id=$1`, t.ID)
	reply, e := callGroq(ctx, "أنت محسن داخل Goal Engine. أعد تنفيذ المهمة مع تطبيق ملاحظة المراجع. أخرج نتيجة عملية قابلة للمراجعة.", refine, 650)
	if e != nil {
		_, _ = db.Exec(ctx, `UPDATE tasks SET status='failed' WHERE id=$1`, t.ID)
		http.Error(w, e.Error(), 502)
		return
	}
	t.Attempts++
	t.Response = reply
	t.Status = "pending"
	t.UserFeedback = feedback
	_, e = db.Exec(ctx, `UPDATE tasks SET response=$1,status='pending',user_feedback=$2,attempts=$3 WHERE id=$4`, reply, feedback, t.Attempts, t.ID)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	_, _ = db.Exec(ctx, `INSERT INTO task_events(task_id,attempt,status,response,feedback) VALUES($1,$2,'pending',$3,$4)`, t.ID, t.Attempts, reply, feedback)
	writeJSON(w, t)
}

func main() {
	if e := initDB(); e != nil {
		log.Printf("DB warning: %v", e)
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
	log.Printf("Starting Goal Engine on port %s", port)
	log.Fatal(http.ListenAndServe("0.0.0.0:"+port, nil))
}
