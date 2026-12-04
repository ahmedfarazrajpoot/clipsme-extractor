// ClipsMe download Worker - free Cloudflare Worker - no VPS needed
// OPTIONAL: your own download endpoint that YOU run or choose (for example
// your own yt-dlp server). Leave empty and this Worker only fetches direct
// video-file links itself. Nothing is sent anywhere else.
var UPSTREAM = "__EXTRACTOR_URL__"; // e.g. https://extractor.example.com — set when the own yt-dlp server is live; leave empty to relay direct files only
addEventListener("fetch", function(event) { event.respondWith(handleRequest(event.request)); });
async function handleRequest(request) {
  var cors = {"Access-Control-Allow-Origin": "*", "Access-Control-Allow-Methods": "GET, OPTIONS", "Access-Control-Allow-Headers": "Content-Type"};
  if (request.method === "OPTIONS") return new Response(null, { headers: cors });
  var reqUrl = new URL(request.url);
  var target = reqUrl.searchParams.get("url") || "";
  var quality = reqUrl.searchParams.get("quality") || "720";
  if (!target) return new Response(JSON.stringify({ error: "missing url" }), { status: 400, headers: Object.assign({}, cors, {"Content-Type": "application/json"}) });
  if (UPSTREAM) return Response.redirect(UPSTREAM.replace(/\/+$/, "") + "/download?url=" + encodeURIComponent(target) + "&quality=" + encodeURIComponent(String(quality)), 302);
  if (/\.(mp4|webm|mov|m4v)(\?|#|$)/i.test(target)) return Response.redirect(target, 302);
  try {
    var res = await fetch(target, { redirect: "follow" });
    var ct = res.headers.get("content-type") || "";
    if (res.ok && (/video\//.test(ct) || /octet-stream/.test(ct))) return Response.redirect(res.url, 302);
  } catch (err) {}
  return new Response(JSON.stringify({ error: "not a direct video file - set UPSTREAM in this Worker code to your own extractor endpoint for platform pages" }), { status: 502, headers: Object.assign({}, cors, {"Content-Type": "application/json"}) });
}