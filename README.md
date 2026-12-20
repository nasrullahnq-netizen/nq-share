# NQ Share

اپلیکیشن انتقال سریع فایل به‌صورت آفلاین در شبکه محلی (Flutter) همراه با:
- کشف خودکار دستگاه‌ها (UDP Broadcast)
- اتصال فوری با QR Code و توکن سشن موقت
- تایید دستی دریافت فایل (Accept / Reject)
- استریم فایل با نمایش سرعت لحظه‌ای (MB/s)

## ساخت APK به‌صورت محلی
```bash
flutter clean
flutter pub get
flutter analyze
flutter build apk --release
```

## ساخت APK با GitHub Actions
این پروژه شامل فایل `.github/workflows/build_apk.yml` است که با Push روی شاخه `main` یا اجرای دستی، فایل‌های APK را می‌سازد.
