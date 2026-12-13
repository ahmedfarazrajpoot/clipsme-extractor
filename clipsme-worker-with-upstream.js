// ClipsMe download Worker - free Cloudflare Worker - no VPS needed
// OPTIONAL: your own download endpoint that YOU run or choose (for example
// your own yt-dlp server). Leave empty and this Worker only fetches direct
// video-file links itself. Nothing is sent anywhere else.
var UPSTREAM = "__EXTRACTOR_URL__"; // e.g. https://extractor.example.com — set when the own yt-dlp server is live; leave empty to relay direct files only
function isSafePublicHttpUrl(raw) {
  try {
    var u = new URL(raw);
    if (u.protocol !== "https:" && u.protocol !== "http:") return false;
    var h = (u.hostname || "").toLowerCase();
    if (u.username || u.password || u.port || h.endsWith(".") || !h.includes(".") || h.endsWith(".localhost") || h === "localhost" || h.endsWith(".local") || h.endsWith(".internal") || /^\d+\.\d+\.\d+\.\d+$/.test(h) || h.indexOf(":") > -1) return false;
    return true;
  } catch (e) { return false; }
}
addEventListener("fetch", function(event) { event.respondWith(handleRequest(event.request)); });
async function handleRequest(request) {
  var cors = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Access-Control-Expose-Headers": "Content-Disposition, X-ClipsMe-Trimmed"
  };
  if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: cors });
  if (request.method !== "GET") return new Response(null, {status:405,headers:cors});
  function redirect(location) {
    return new Response(null, {status:302,headers:Object.assign({},cors,{Location:location})});
  }
  var reqUrl = new URL(request.url);
  var target = (reqUrl.searchParams.get("url") || "").trim();
  var quality = /^\d{3,4}$/.test(reqUrl.searchParams.get("quality") || "") ? reqUrl.searchParams.get("quality") : "1080";
  if (!isSafePublicHttpUrl(target)) return new Response(JSON.stringify({ error: "valid public http(s) url required" }), { status: 400, headers: Object.assign({}, cors, {"Content-Type": "application/json"}) });
  if (/^https?:\/\//i.test(UPSTREAM)) return redirect(UPSTREAM.replace(/\/+$/, "") + "/download?url=" + encodeURIComponent(target) + "&quality=" + encodeURIComponent(quality));
  if (/\.(mp4|webm|mov|m4v)(\?|#|$)/i.test(target)) return redirect(target);
  return new Response(JSON.stringify({ error: "not a direct video file - set UPSTREAM in this Worker code to your own extractor endpoint for platform pages" }), { status: 502, headers: Object.assign({}, cors, {"Content-Type": "application/json"}) });
}