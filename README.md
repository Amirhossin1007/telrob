# Telegram to Rubika

ربات تلگرام که فایل‌های کاربر را به سیو مسیج یا پیوی کاربران روبیکا منتقل می‌کند.

## نصب روی سرور (Ubuntu/Debian)

```bash
git clone https://github.com/USERNAME/REPO.git /opt/telegram-to-rubika
cd /opt/telegram-to-rubika
sudo bash install.sh install
```

بعد از نصب، دستور `telrob` از هر جایی در دسترس است.

## استفاده از telrob

| دستور | شماره منو | کار |
|---|---|---|
| `telrob` | | منوی تعاملی |
| `telrob 6` | 6 | اجرای گزینه همان شماره |
| `telrob install` | 1 | نصب یا نصب مجدد |
| `telrob update` | 2 | اپدیت از گیت‌هاب و کتابخانه‌ها |
| `telrob start [bot\|worker\|all]` | 3 | روشن کردن |
| `telrob stop [bot\|worker\|all]` | 4 | خاموش کردن |
| `telrob restart [bot\|worker\|all]` | 5 | ری‌استارت |
| `telrob status` | 6 | وضعیت سرویس‌ها و صف |
| `telrob logs` | 7 | لاگ زنده |
| `telrob config` | 8 | ویرایش تنظیمات (`.env`) |
| `telrob uninstall` | 9 | حذف سرویس‌ها و دستور telrob |

## نکات

- `update` فقط وقتی کار می‌کند که پوشه با `git clone` ساخته شده باشد. تنظیمات، سشن‌ها و صف حفظ می‌شوند. اگر خود `install.sh` در اپدیت عوض شود، اسکریپت خودش با نسخه جدید ادامه می‌دهد.
- برای مخزن خصوصی، قبل از `update` باید دسترسی گیت روی سرور تنظیم باشد.
- `uninstall` دو مرحله تأیید دارد. حذف پوشه باعث پاک شدن سشن‌های روبیکای کاربران می‌شود.
- هر کاربر با دکمه «مدیریت اکانت‌ها» اکانت روبیکای خودش را اضافه می‌کند. ادمین علاوه بر این دکمه «پنل مدیریت» را دارد.
