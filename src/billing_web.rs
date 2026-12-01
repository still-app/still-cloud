use crate::{ApiError, AppState};
use axum::{extract::State, response::Html};

pub(crate) async fn checkout_page(State(state): State<AppState>) -> Result<Html<String>, ApiError> {
    let paddle = state.paddle.as_ref().ok_or(ApiError::BillingUnavailable)?;
    let environment = if paddle.sandbox {
        "Paddle.Environment.set('sandbox');"
    } else {
        ""
    };
    let mode_badge = if paddle.sandbox {
        "SANDBOX CHECKOUT"
    } else {
        "STILL CLOUD"
    };
    // The validated public token contains no HTML delimiters. API keys and
    // webhook secrets are never sent to the checkout page.
    Ok(Html(format!(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Still Cloud — Checkout</title>
<style>
  :root{{--bg:#11171c;--surface:#11171ce6;--ink:#f4f3ef;--muted:#bec6cb;--line:#ffffff2b;color-scheme:dark;}}
  .brand{{display:flex;align-items:center;gap:12px;margin-bottom:28px;font-size:21px;text-decoration:none;}}
  *{{box-sizing:border-box;border-radius:0;}}
  body{{margin:0;min-height:100vh;display:grid;place-items:center;padding:32px 20px;background:var(--bg) url("/assets/blue-marble.webp") no-repeat right center/auto 100vh;color:var(--ink);font:15px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI","Inter","Noto Sans SC",sans-serif;-webkit-font-smoothing:antialiased;}}
  main{{width:100%;max-width:520px;background:var(--surface);backdrop-filter:blur(18px);border:1px solid var(--line);padding:36px 32px;}}
  .eyebrow{{font-size:11px;letter-spacing:0.14em;text-transform:uppercase;color:var(--muted);margin:0 0 12px;}}
  h1{{margin:0 0 10px;font-size:26px;font-weight:600;letter-spacing:-0.02em;}}
  p{{margin:0 0 16px;color:var(--muted);}}
  .note{{border-top:1px solid var(--line);padding-top:16px;margin-top:20px;font-size:13px;}}
  a{{color:var(--ink);text-decoration:underline;text-underline-offset:3px;}}
</style>
</head>
<body>
<main>
  <a class="brand" href="/"><img src="/assets/still-mark.svg" alt="" width="48" height="48">Still</a>
  <p class="eyebrow">{mode_badge}</p>
  <h1>Still Cloud checkout</h1>
  <p id="checkout-status">Complete your one-time payment in Paddle. Return to your account to check your confirmed Still Cloud access.</p>
  <p lang="zh-Hans" id="checkout-status-zh">请在 Paddle 支付窗口完成一次性买断付款，再返回账户查看实际 Cloud 权限状态。付款处理与权益确认可能需要一点时间。</p>
  <p><a href="/account">Return to account / 返回账户 ↗</a></p>
  <div class="note">
    Payments are processed by <strong>Paddle.com</strong> as Merchant of Record.
    <a href="/terms">Terms</a> · <a href="/privacy">Privacy</a> · <a href="/refund">Refund policy</a>
  </div>
</main>
<script src="https://cdn.paddle.com/paddle/v2/paddle.js"></script>
<script>
{environment}
Paddle.Initialize({{
  token:'{}',
  eventCallback:function(evt){{
    if(evt&&evt.name==='checkout.completed'){{
      var en=document.getElementById('checkout-status');
      var zh=document.getElementById('checkout-status-zh');
      if(en)en.textContent='Payment received. Confirming your Still Cloud lifetime access — you can return to Still or open your account page.';
      if(zh)zh.textContent='已收到付款，正在确认 Still Cloud 永久权益。你可以直接返回 Still 客户端（将自动生效），或前往账户页查看状态。';
    }}
  }}
}});
</script>
</body>
</html>"#,
        paddle.client_token
    )))
}
