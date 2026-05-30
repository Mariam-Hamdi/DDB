const http = require("http");

const port = Number(process.env.PORT || 8092);

function analyze(text) {
  const normalized = text.toLowerCase().replace(/[^a-z0-9_\s]/g, " ");
  const words = normalized.split(/\s+/).filter(Boolean);
  const uniqueWords = [...new Set(words)];
  const vowels = (text.match(/[aeiou]/gi) || []).length;
  const consonants = (text.match(/[bcdfghjklmnpqrstvwxyz]/gi) || []).length;

  return {
    worker: "node-worker",
    stack: "Node.js standard library",
    unique_word_count: uniqueWords.length,
    vowels,
    consonants,
    preview_reverse: text.split("").reverse().join("").slice(0, 80),
    top_words: uniqueWords.slice(0, 8)
  };
}

http.createServer((req, res) => {
  if (req.method !== "POST" || req.url !== "/analyze") {
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: "not found" }));
    return;
  }

  let body = "";
  req.on("data", chunk => body += chunk);
  req.on("end", () => {
    try {
      const payload = JSON.parse(body || "{}");
      const output = analyze(payload.text || "");
      const data = JSON.stringify(output);
      res.writeHead(200, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(data) });
      res.end(data);
    } catch (error) {
      const data = JSON.stringify({ error: "invalid json" });
      res.writeHead(400, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(data) });
      res.end(data);
    }
  });
}).listen(port, "0.0.0.0", () => {
  console.log(`node bonus worker listening on :${port}`);
});
