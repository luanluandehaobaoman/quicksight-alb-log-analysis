#!/bin/bash
# 生成多样化的 ALB 流量（10,000 条请求）

ALB_DNS="quicksight-demo-alb-777801387.us-east-1.elb.amazonaws.com"
TOTAL=10000
COUNT=0

# 多样化的 URL 路径
PATHS=(
  "/"
  "/api/"
  "/products/"
  "/users/"
  "/search/"
  "/health/"
  "/api/v1/data"
  "/api/v2/data"
  "/products/electronics"
  "/products/books"
  "/products/clothing"
  "/users/profile"
  "/users/settings"
  "/search/results"
  "/login"
  "/logout"
  "/register"
  "/dashboard"
  "/about"
  "/contact"
  "/faq"
  "/terms"
  "/privacy"
  "/blog"
  "/blog/post-1"
  "/blog/post-2"
  "/cart"
  "/checkout"
  "/orders"
  "/orders/history"
)

# 多样化的查询参数
QUERY_PARAMS=(
  ""
  "?page=1"
  "?page=2&size=10"
  "?sort=asc"
  "?sort=desc&field=name"
  "?q=laptop"
  "?q=phone&category=electronics"
  "?id=12345"
  "?lang=en"
  "?lang=zh&region=cn"
  "?filter=active"
  "?filter=new&price=100"
  "?start=0&limit=50"
  "?format=json"
  "?format=xml"
  "?debug=true"
  "?token=abc123"
  "?ref=google"
  "?ref=facebook&campaign=summer"
  "?utm_source=email&utm_medium=newsletter"
)

# 多样化的 User-Agent
USER_AGENTS=(
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15"
  "Mozilla/5.0 (X11; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/121.0"
  "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
  "Mozilla/5.0 (iPad; CPU OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
  "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36"
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Edge/120.0.0.0 Safari/537.36"
  "curl/8.4.0"
  "python-requests/2.31.0"
  "PostmanRuntime/7.36.0"
  "axios/1.6.0"
  "Go-http-client/2.0"
  "Java/17.0.1"
  "okhttp/4.12.0"
  "Googlebot/2.1 (+http://www.google.com/bot.html)"
  "Bingbot/2.0 (+http://www.bing.com/bingbot.htm)"
  "Mozilla/5.0 (compatible; YandexBot/3.0; +http://yandex.com/bots)"
  "Mozilla/5.0 (compatible; Baiduspider/2.0; +http://www.baidu.com/search/spider.html)"
  "Slackbot-LinkExpanding 1.0 (+https://api.slack.com/robots)"
  "Twitterbot/1.0"
)

# 多样化的 HTTP 方法
METHODS=("GET" "GET" "GET" "GET" "GET" "GET" "POST" "POST" "PUT" "DELETE" "PATCH" "HEAD" "OPTIONS")

# 多样化的 Content-Type
CONTENT_TYPES=(
  "application/json"
  "application/x-www-form-urlencoded"
  "text/html"
  "text/plain"
  "multipart/form-data"
  "application/xml"
)

# 多样化的 Accept-Language
ACCEPT_LANGS=(
  "en-US,en;q=0.9"
  "zh-CN,zh;q=0.9,en;q=0.8"
  "ja-JP,ja;q=0.9"
  "ko-KR,ko;q=0.9"
  "de-DE,de;q=0.9"
  "fr-FR,fr;q=0.9"
  "es-ES,es;q=0.9"
  "pt-BR,pt;q=0.9"
  "ru-RU,ru;q=0.9"
  "ar-SA,ar;q=0.9"
)

# 多样化的 Referer
REFERERS=(
  ""
  "https://www.google.com/"
  "https://www.bing.com/search?q=demo"
  "https://www.facebook.com/"
  "https://twitter.com/"
  "https://www.linkedin.com/"
  "https://www.reddit.com/"
  "https://news.ycombinator.com/"
  "https://github.com/"
  "https://stackoverflow.com/"
  "https://example.com/dashboard"
  "https://internal.company.com/admin"
)

# 模拟的 X-Forwarded-For IP（模拟来自不同源的流量）
XFF_IPS=(
  "203.0.113.1"
  "198.51.100.50"
  "192.0.2.100"
  "172.217.14.206"
  "151.101.1.140"
  "104.244.42.1"
  "13.107.42.14"
  "31.13.71.36"
  "185.199.108.153"
  "140.82.121.4"
)

echo "开始发送 $TOTAL 条多样化请求到 ALB..."
echo "ALB: $ALB_DNS"

# 使用并发加速，每批 50 个请求
BATCH_SIZE=50

send_request() {
  local path_idx=$((RANDOM % ${#PATHS[@]}))
  local query_idx=$((RANDOM % ${#QUERY_PARAMS[@]}))
  local ua_idx=$((RANDOM % ${#USER_AGENTS[@]}))
  local method_idx=$((RANDOM % ${#METHODS[@]}))
  local ct_idx=$((RANDOM % ${#CONTENT_TYPES[@]}))
  local lang_idx=$((RANDOM % ${#ACCEPT_LANGS[@]}))
  local ref_idx=$((RANDOM % ${#REFERERS[@]}))
  local xff_idx=$((RANDOM % ${#XFF_IPS[@]}))

  local url="http://${ALB_DNS}${PATHS[$path_idx]}${QUERY_PARAMS[$query_idx]}"
  local method="${METHODS[$method_idx]}"
  local ua="${USER_AGENTS[$ua_idx]}"
  local ct="${CONTENT_TYPES[$ct_idx]}"
  local lang="${ACCEPT_LANGS[$lang_idx]}"
  local ref="${REFERERS[$ref_idx]}"

  # 随机生成最后一段 IP
  local last_octet=$((RANDOM % 254 + 1))
  local xff_base="${XFF_IPS[$xff_idx]}"
  local xff="${xff_base%.*}.$last_octet"

  local cmd="curl -s -o /dev/null -w '%{http_code}' -X $method"
  cmd="$cmd -H 'User-Agent: $ua'"
  cmd="$cmd -H 'Accept-Language: $lang'"
  cmd="$cmd -H 'X-Forwarded-For: $xff'"

  if [ -n "$ref" ]; then
    cmd="$cmd -H 'Referer: $ref'"
  fi

  # POST/PUT/PATCH 请求带 body
  if [ "$method" = "POST" ] || [ "$method" = "PUT" ] || [ "$method" = "PATCH" ]; then
    cmd="$cmd -H 'Content-Type: $ct'"
    cmd="$cmd -d '{\"key\":\"value_$RANDOM\",\"timestamp\":$(date +%s)}'"
  fi

  cmd="$cmd '$url'"
  eval $cmd 2>/dev/null
}

export -f send_request
export ALB_DNS PATHS QUERY_PARAMS USER_AGENTS METHODS CONTENT_TYPES ACCEPT_LANGS REFERERS XFF_IPS

for batch_start in $(seq 1 $BATCH_SIZE $TOTAL); do
  batch_end=$((batch_start + BATCH_SIZE - 1))
  if [ $batch_end -gt $TOTAL ]; then
    batch_end=$TOTAL
  fi

  # 并行发送一批
  for i in $(seq $batch_start $batch_end); do
    send_request &
  done
  wait

  COUNT=$batch_end
  if [ $((COUNT % 500)) -eq 0 ] || [ $COUNT -eq $TOTAL ]; then
    echo "[$(date '+%H:%M:%S')] 已发送 $COUNT / $TOTAL 条请求"
  fi
done

echo ""
echo "完成！共发送 $TOTAL 条多样化请求"
echo "请求特征包括："
echo "  - ${#PATHS[@]} 种不同 URL 路径"
echo "  - ${#QUERY_PARAMS[@]} 种查询参数组合"
echo "  - ${#USER_AGENTS[@]} 种 User-Agent（浏览器/爬虫/SDK）"
echo "  - ${#METHODS[@]} 种 HTTP 方法（GET/POST/PUT/DELETE/PATCH/HEAD/OPTIONS）"
echo "  - ${#ACCEPT_LANGS[@]} 种语言偏好"
echo "  - ${#REFERERS[@]} 种 Referer 来源"
echo "  - 随机 X-Forwarded-For IP"
