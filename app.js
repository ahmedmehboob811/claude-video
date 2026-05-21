const express = require('express');
const { spawn } = require('child_process');
const path = require('path');
const fs = require('fs');
const os = require('os');

const app = express();
app.use(express.json({ limit: '50mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const CLAUDE_PATH = 'C:\\Users\\Shayan\\.local\\bin\\claude.exe';

// ── In-memory conversation history (per session) ──
const sessions = new Map();

function getSession(sessionId) {
  if (!sessions.has(sessionId)) {
    sessions.set(sessionId, { history: [], createdAt: Date.now() });
  }
  return sessions.get(sessionId);
}

// ── File serve endpoint ──
app.get('/file', (req, res) => {
  const filePath = req.query.path;
  if (!filePath || !fs.existsSync(filePath)) {
    return res.status(404).json({ error: 'File not found' });
  }
  res.sendFile(filePath);
});

// ── Video serve endpoint (range-request support for <video>) ──
app.get('/video', (req, res) => {
  const filePath = req.query.path;
  if (!filePath || !fs.existsSync(filePath)) {
    return res.status(404).json({ error: 'Video not found' });
  }

  const stat = fs.statSync(filePath);
  const fileSize = stat.size;
  const range = req.headers.range;
  const ext = path.extname(filePath).toLowerCase();
  const mimeMap = {
    '.mp4': 'video/mp4', '.webm': 'video/webm',
    '.mov': 'video/quicktime', '.mkv': 'video/x-matroska',
    '.avi': 'video/x-msvideo',
  };
  const mimeType = mimeMap[ext] || 'video/mp4';

  if (range) {
    const parts = range.replace(/bytes=/, '').split('-');
    const start = parseInt(parts[0], 10);
    const end = parts[1] ? parseInt(parts[1], 10) : fileSize - 1;
    const chunkSize = end - start + 1;
    const file = fs.createReadStream(filePath, { start, end });
    res.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${fileSize}`,
      'Accept-Ranges': 'bytes',
      'Content-Length': chunkSize,
      'Content-Type': mimeType,
    });
    file.pipe(res);
  } else {
    res.writeHead(200, {
      'Content-Length': fileSize,
      'Content-Type': mimeType,
      'Accept-Ranges': 'bytes',
    });
    fs.createReadStream(filePath).pipe(res);
  }
});

// ── Session history endpoint ──
app.get('/history/:sessionId', (req, res) => {
  const session = getSession(req.params.sessionId);
  res.json({ history: session.history });
});

// ── Clear session ──
app.delete('/history/:sessionId', (req, res) => {
  sessions.delete(req.params.sessionId);
  res.json({ ok: true });
});

// ── Chat endpoint with memory + streaming ──
app.post('/chat', (req, res) => {
  const { message, sessionId = 'default' } = req.body;
  if (!message) return res.status(400).json({ error: 'Message required' });

  const session = getSession(sessionId);

  // Build full prompt with history for context
  let fullPrompt = '';
  if (session.history.length > 0) {
    fullPrompt += '=== CONVERSATION HISTORY (for context) ===\n';
    for (const turn of session.history) {
      fullPrompt += `User: ${turn.user}\nAssistant: ${turn.assistant}\n\n`;
    }
    fullPrompt += '=== CURRENT MESSAGE ===\n';
  }
  fullPrompt += message;

  console.log('📩 Message:', message, '| Session:', sessionId, '| History turns:', session.history.length);

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no'); // disable nginx buffering if any
  res.flushHeaders();

  const claude = spawn(CLAUDE_PATH, [
    '-p',
    '--output-format', 'stream-json',
    '--verbose',
    '--dangerously-skip-permissions',
    fullPrompt,
  ], {
    env: process.env,
    cwd: process.env.USERPROFILE,
  });

  console.log('🚀 Claude PID:', claude.pid);

  let buffer = '';
  let assistantReply = '';

  // ── Heartbeat to prevent connection timeout ──
  const heartbeat = setInterval(() => {
    if (!res.writableEnded) res.write(': ping\n\n');
  }, 15000);

  function cleanup() {
    clearInterval(heartbeat);
  }

  claude.stdout.on('data', (data) => {
    const raw = data.toString();
    buffer += raw;
    const lines = buffer.split('\n');
    buffer = lines.pop();

    for (const line of lines) {
      if (!line.trim()) continue;
      try {
        const json = JSON.parse(line);

        // ── Stream text tokens immediately ──
        if (json.type === 'assistant') {
          const content = json.message?.content;
          if (Array.isArray(content)) {
            for (const block of content) {
              if (block.type === 'text' && block.text) {
                assistantReply += block.text;
                // Send token-by-token for smooth streaming
                for (const char of block.text) {
                  if (!res.writableEnded) {
                    res.write(`data: ${JSON.stringify({ token: char })}\n\n`);
                  }
                }
              }
            }
          }
        }

        // ── Tool use (video generation detection) ──
        if (json.type === 'tool_use' || json.type === 'tool_result') {
          if (!res.writableEnded) {
            res.write(`data: ${JSON.stringify({ tool: json })}\n\n`);
          }
        }

        // ── Result: check for generated video paths ──
        if (json.type === 'result') {
          // Scan assistant reply for video file paths
          const videoPattern = /([A-Za-z]:\\[^\s"']+\.(mp4|webm|mov|mkv|avi))|(\/([\w/.-]+)\.(mp4|webm|mov|mkv|avi))/gi;
          const videos = [...(assistantReply.match(videoPattern) || [])];

          // Also check result output
          const resultText = json.result || '';
          const moreVideos = [...(resultText.match(videoPattern) || [])];
          const allVideos = [...new Set([...videos, ...moreVideos])];

          // Save to history
          session.history.push({ user: message, assistant: assistantReply });
          // Keep last 20 turns to avoid huge prompts
          if (session.history.length > 20) session.history.shift();

          if (!res.writableEnded) {
            res.write(`data: ${JSON.stringify({ done: true, videos: allVideos })}\n\n`);
            res.end();
          }
          cleanup();
        }

      } catch (e) {
        console.log('⚠ Parse error:', e.message, '| line:', line.slice(0, 80));
      }
    }
  });

  claude.stderr.on('data', (data) => {
    const txt = data.toString();
    console.error('❌ STDERR:', txt);
    // Forward non-fatal stderr as info
    if (!res.writableEnded && txt.trim()) {
      res.write(`data: ${JSON.stringify({ info: txt.trim() })}\n\n`);
    }
  });

  claude.on('close', (code) => {
    console.log('🔚 Claude closed — code:', code);
    cleanup();
    if (!res.writableEnded) {
      res.write(`data: ${JSON.stringify({ done: true, videos: [] })}\n\n`);
      res.end();
    }
  });

  claude.on('error', (err) => {
    console.error('💥 Spawn error:', err.message);
    cleanup();
    if (!res.writableEnded) {
      res.write(`data: ${JSON.stringify({ error: err.message })}\n\n`);
      res.end();
    }
  });

  res.on('close', () => {
    cleanup();
    if (!claude.killed) {
      console.log('🔌 Browser disconnected — killing claude');
      claude.kill();
    }
  });
});

app.listen(3000, () => {
  console.log('✅ Server running → http://localhost:3000');
});
