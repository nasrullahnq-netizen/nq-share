import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:device_info_plus/device_info_plus.dart';
import 'package:file_picker/file_picker.dart';
import 'package:flutter/material.dart';
import 'package:mobile_scanner/mobile_scanner.dart';
import 'package:network_info_plus/network_info_plus.dart';
import 'package:path_provider/path_provider.dart';
import 'package:permission_handler/permission_handler.dart';
import 'package:qr_flutter/qr_flutter.dart';

void main() {
  WidgetsFlutterBinding.ensureInitialized();
  runApp(const NQShareApp());
}

class NQShareApp extends StatelessWidget {
  const NQShareApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'NQ Share',
      debugShowCheckedModeBanner: false,
      theme: ThemeData.dark(useMaterial3: true).copyWith(
        colorScheme: ColorScheme.fromSeed(
          seedColor: const Color(0xFF38BDF8),
          brightness: Brightness.dark,
        ),
      ),
      home: const HomeScreen(),
    );
  }
}

class PeerDevice {
  final String name;
  final String ip;
  final int port;
  final String? sessionToken;
  final DateTime lastSeen;

  const PeerDevice({
    required this.name,
    required this.ip,
    required this.port,
    this.sessionToken,
    required this.lastSeen,
  });
}

class IncomingTransferRequest {
  final String requestId;
  final String senderName;
  final String fileName;
  final int fileSize;
  final String? sessionToken;
  final bool tokenMatched;

  const IncomingTransferRequest({
    required this.requestId,
    required this.senderName,
    required this.fileName,
    required this.fileSize,
    this.sessionToken,
    this.tokenMatched = false,
  });
}

enum TransferState {
  idle,
  connecting,
  waitingApproval,
  transferring,
  rejected,
  completed,
  error,
}

class TransferProgress {
  final String fileName;
  final int bytesTransferred;
  final int totalBytes;
  final double speedMBps;
  final TransferState state;
  final String message;

  const TransferProgress({
    this.fileName = '',
    this.bytesTransferred = 0,
    this.totalBytes = 0,
    this.speedMBps = 0.0,
    this.state = TransferState.idle,
    this.message = 'آماده برای انتقال',
  });

  double get ratio =>
      totalBytes > 0 ? (bytesTransferred / totalBytes).clamp(0.0, 1.0) : 0.0;
}

class SessionTokenGenerator {
  static String generate({int length = 16}) {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    final rand = Random.secure();
    return List.generate(length, (_) => chars[rand.nextInt(chars.length)])
        .join();
  }
}

class QrService {
  static const String scheme = 'nqshare';
  static const int defaultTransferPort = 45455;

  Future<String?> getLocalIpv4() async {
    try {
      final info = NetworkInfo();
      final wifiIp = await info.getWifiIP();
      if (wifiIp != null && _isValidIpv4(wifiIp)) {
        return wifiIp;
      }
    } catch (_) {}

    try {
      final interfaces = await NetworkInterface.list(
        type: InternetAddressType.IPv4,
        includeLinkLocal: false,
      );
      for (final iface in interfaces) {
        for (final addr in iface.addresses) {
          if (!addr.isLoopback && _isValidIpv4(addr.address)) {
            return addr.address;
          }
        }
      }
    } catch (_) {}
    return null;
  }

  String buildConnectPayload({
    required String deviceName,
    required String ip,
    int port = defaultTransferPort,
    String? sessionToken,
  }) {
    final query = <String, String>{
      'name': deviceName,
      'ip': ip,
      'port': port.toString(),
      if (sessionToken != null && sessionToken.isNotEmpty) 'token': sessionToken,
    };
    return Uri(scheme: scheme, host: 'connect', queryParameters: query)
        .toString();
  }

  PeerDevice? parseConnectPayload(String rawValue) {
    final trimmed = rawValue.trim();

    final uri = Uri.tryParse(trimmed);
    if (uri != null && uri.scheme == scheme && uri.host == 'connect') {
      final ip = uri.queryParameters['ip'];
      final name = uri.queryParameters['name'] ?? 'NQ Device';
      final port =
          int.tryParse(uri.queryParameters['port'] ?? '') ?? defaultTransferPort;
      final token = uri.queryParameters['token'];
      if (ip != null && _isValidIpv4(ip) && port > 0 && port <= 65535) {
        return PeerDevice(
          name: Uri.decodeComponent(name),
          ip: ip,
          port: port,
          sessionToken: token,
          lastSeen: DateTime.now(),
        );
      }
    }

    try {
      final decoded = jsonDecode(trimmed);
      if (decoded is Map<String, dynamic> && decoded['app'] == 'NQ_SHARE') {
        final ip = decoded['ip'] as String?;
        final port = (decoded['port'] as num?)?.toInt() ?? defaultTransferPort;
        final name = decoded['name'] as String? ?? 'NQ Device';
        final token = decoded['token'] as String?;
        if (ip != null && _isValidIpv4(ip)) {
          return PeerDevice(
            name: name,
            ip: ip,
            port: port,
            sessionToken: token,
            lastSeen: DateTime.now(),
          );
        }
      }
    } catch (_) {}

    return null;
  }

  bool _isValidIpv4(String ip) {
    final parts = ip.split('.');
    if (parts.length != 4) return false;
    return parts.every((p) {
      final n = int.tryParse(p);
      return n != null && n >= 0 && n <= 255;
    });
  }
}

class DiscoveryService {
  static const int discoveryPort = 45454;
  static const int transferPort = 45455;

  RawDatagramSocket? _socket;
  Timer? _broadcastTimer;
  Timer? _cleanupTimer;

  final Map<String, PeerDevice> _peers = {};
  final _peersController = StreamController<List<PeerDevice>>.broadcast();
  Stream<List<PeerDevice>> get peersStream => _peersController.stream;

  String _deviceName = 'NQ Device';

  Future<void> start(String deviceName) async {
    _deviceName = deviceName;
    if (_socket != null) return;

    try {
      _socket = await RawDatagramSocket.bind(
        InternetAddress.anyIPv4,
        discoveryPort,
        reuseAddress: true,
      );
      _socket!.broadcastEnabled = true;

      _socket!.listen((event) {
        if (event == RawSocketEvent.read) {
          final datagram = _socket?.receive();
          if (datagram == null) return;
          try {
            final msg =
                jsonDecode(utf8.decode(datagram.data)) as Map<String, dynamic>;
            if (msg['app'] == 'NQ_SHARE' && msg['name'] != _deviceName) {
              final ip = datagram.address.address;
              _peers[ip] = PeerDevice(
                name: msg['name'] as String? ?? 'NQ Device',
                ip: ip,
                port: (msg['port'] as num?)?.toInt() ?? transferPort,
                lastSeen: DateTime.now(),
              );
              _emitPeers();
            }
          } catch (_) {}
        }
      });

      _broadcastTimer =
          Timer.periodic(const Duration(seconds: 2), (_) => _sendBeacon());
      _cleanupTimer =
          Timer.periodic(const Duration(seconds: 5), (_) => _removeStalePeers());
      _sendBeacon();
    } catch (_) {}
  }

  void _sendBeacon() {
    final sock = _socket;
    if (sock == null) return;
    final payload = utf8.encode(jsonEncode({
      'app': 'NQ_SHARE',
      'name': _deviceName,
      'port': transferPort,
    }));
    try {
      sock.send(payload, InternetAddress('255.255.255.255'), discoveryPort);
    } catch (_) {}
  }

  void _removeStalePeers() {
    final now = DateTime.now();
    _peers.removeWhere((_, peer) => now.difference(peer.lastSeen).inSeconds > 8);
    _emitPeers();
  }

  void _emitPeers() {
    if (!_peersController.isClosed) {
      _peersController.add(_peers.values.toList());
    }
  }

  void dispose() {
    _broadcastTimer?.cancel();
    _cleanupTimer?.cancel();
    _socket?.close();
    _socket = null;
    if (!_peersController.isClosed) {
      _peersController.close();
    }
  }
}

typedef ApprovalCallback = Future<bool> Function(IncomingTransferRequest request);

class TransferService {
  static const int port = 45455;
  ServerSocket? _server;

  String? _activeSessionToken;
  DateTime? _tokenExpiry;
  ApprovalCallback? onApprovalRequested;

  final _progressController = StreamController<TransferProgress>.broadcast();
  Stream<TransferProgress> get progressStream => _progressController.stream;

  void setSessionToken(String token, {Duration ttl = const Duration(minutes: 5)}) {
    _activeSessionToken = token;
    _tokenExpiry = DateTime.now().add(ttl);
  }

  void clearSessionToken() {
    _activeSessionToken = null;
    _tokenExpiry = null;
  }

  bool _isTokenValid(String? incomingToken) {
    if (_activeSessionToken == null || incomingToken == null) return false;
    if (_tokenExpiry != null && DateTime.now().isAfter(_tokenExpiry!)) {
      clearSessionToken();
      return false;
    }
    return _activeSessionToken == incomingToken;
  }

  Future<void> startReceiver() async {
    if (_server != null) return;
    _server = await ServerSocket.bind(InternetAddress.anyIPv4, port);
    _emitProgress(const TransferProgress(
      state: TransferState.idle,
      message: 'آماده دریافت فایل با تایید دستی...',
    ));

    _server!.listen((Socket client) {
      _handleIncomingClient(client);
    });
  }

  void _emitProgress(TransferProgress progress) {
    if (!_progressController.isClosed) {
      _progressController.add(progress);
    }
  }

  Future<void> _handleIncomingClient(Socket client) async {
    final buffer = <int>[];
    bool offerHandled = false;
    bool accepted = false;
    String fileName = 'file';
    int fileSize = 0;
    int receivedBytes = 0;
    IOSink? outSink;
    final stopwatch = Stopwatch();

    void sendJsonLine(Map<String, dynamic> payload) {
      try {
        client.add(utf8.encode('${jsonEncode(payload)}\n'));
      } catch (_) {}
    }

    client.listen(
      (data) async {
        if (!offerHandled) {
          buffer.addAll(data);
          final sepIndex = buffer.indexOf(10);
          if (sepIndex == -1) return;

          final offerLine = utf8.decode(buffer.sublist(0, sepIndex));
          final remainingBytes = buffer.sublist(sepIndex + 1);
          buffer.clear();
          offerHandled = true;

          Map<String, dynamic> meta;
          try {
            meta = jsonDecode(offerLine) as Map<String, dynamic>;
          } catch (_) {
            sendJsonLine({'status': 'rejected', 'reason': 'invalid_offer'});
            await client.close();
            return;
          }

          if (meta['type'] != 'offer') {
            sendJsonLine({'status': 'rejected', 'reason': 'unsupported_type'});
            await client.close();
            return;
          }

          final senderName = meta['senderName'] as String? ?? 'Unknown Device';
          fileName =
              _sanitizeFileName(meta['name'] as String? ?? 'received_file');
          fileSize = (meta['size'] as num?)?.toInt() ?? 0;
          final token = meta['token'] as String?;
          final tokenMatched = _isTokenValid(token);

          if (!tokenMatched) {
            sendJsonLine(
                {'status': 'rejected', 'reason': 'invalid_or_expired_token'});
            _emitProgress(TransferProgress(
              fileName: fileName,
              state: TransferState.rejected,
              message: 'درخواست نامعتبر از $senderName رد شد.',
            ));
            await client.close();
            return;
          }

          final request = IncomingTransferRequest(
            requestId: DateTime.now().microsecondsSinceEpoch.toString(),
            senderName: senderName,
            fileName: fileName,
            fileSize: fileSize,
            sessionToken: token,
            tokenMatched: true,
          );

          _emitProgress(TransferProgress(
            fileName: fileName,
            totalBytes: fileSize,
            state: TransferState.waitingApproval,
            message: 'در انتظار تایید دریافت $fileName از $senderName...',
          ));

          accepted = onApprovalRequested != null
              ? await onApprovalRequested!(request)
              : false;

          if (!accepted) {
            sendJsonLine({'status': 'rejected', 'reason': 'user_declined'});
            _emitProgress(TransferProgress(
              fileName: fileName,
              state: TransferState.rejected,
              message: 'دریافت $fileName رد شد.',
            ));
            await client.close();
            return;
          }

          clearSessionToken();

          final dir = await getApplicationDocumentsDirectory();
          final outFile = File('${dir.path}/NQShare_$fileName');
          outSink = outFile.openWrite();
          stopwatch.start();

          sendJsonLine({'status': 'accepted'});

          if (remainingBytes.isNotEmpty) {
            outSink!.add(remainingBytes);
            receivedBytes += remainingBytes.length;
          }
          return;
        }

        if (!accepted || outSink == null) return;

        outSink!.add(data);
        receivedBytes += data.length;

        final seconds = stopwatch.elapsedMilliseconds / 1000.0;
        final speed =
            seconds > 0 ? (receivedBytes / (1024 * 1024)) / seconds : 0.0;

        _emitProgress(TransferProgress(
          fileName: fileName,
          bytesTransferred: receivedBytes,
          totalBytes: fileSize,
          speedMBps: speed,
          state: TransferState.transferring,
          message: 'در حال دریافت $fileName...',
        ));
      },
      onDone: () async {
        await outSink?.flush();
        await outSink?.close();
        stopwatch.stop();
        if (accepted) {
          _emitProgress(TransferProgress(
            fileName: fileName,
            bytesTransferred: receivedBytes,
            totalBytes: fileSize,
            state: TransferState.completed,
            message: 'دریافت کامل شد: $fileName',
          ));
        }
      },
      onError: (e) async {
        await outSink?.close();
        stopwatch.stop();
        _emitProgress(TransferProgress(
          state: TransferState.error,
          message: 'خطا در دریافت: $e',
        ));
      },
    );
  }

  Future<void> sendFile({
    required String targetIp,
    required int targetPort,
    required String senderName,
    required File file,
    required String fileName,
    required String? sessionToken,
  }) async {
    final fileSize = await file.length();
    final stopwatch = Stopwatch();

    _emitProgress(TransferProgress(
      fileName: fileName,
      totalBytes: fileSize,
      state: TransferState.connecting,
      message: 'در حال ارسال درخواست به $targetIp...',
    ));

    Socket? socket;
    try {
      socket = await Socket.connect(
        targetIp,
        targetPort,
        timeout: const Duration(seconds: 6),
      );

      final offer = jsonEncode({
        'type': 'offer',
        'senderName': senderName,
        'name': fileName,
        'size': fileSize,
        'token': sessionToken,
      });
      socket.add(utf8.encode('$offer\n'));
      await socket.flush();

      _emitProgress(TransferProgress(
        fileName: fileName,
        totalBytes: fileSize,
        state: TransferState.waitingApproval,
        message: 'منتظر تایید گیرنده برای $fileName...',
      ));

      final responseCompleter = Completer<Map<String, dynamic>>();
      final lineBuffer = <int>[];
      late StreamSubscription<List<int>> sub;

      sub = socket.listen(
        (chunk) {
          final nlIndex = chunk.indexOf(10);
          if (nlIndex == -1) {
            lineBuffer.addAll(chunk);
          } else {
            lineBuffer.addAll(chunk.sublist(0, nlIndex));
            sub.pause();
            try {
              final map =
                  jsonDecode(utf8.decode(lineBuffer)) as Map<String, dynamic>;
              if (!responseCompleter.isCompleted) {
                responseCompleter.complete(map);
              }
            } catch (e) {
              if (!responseCompleter.isCompleted) {
                responseCompleter.completeError(e);
              }
            }
          }
        },
        onError: (e) {
          if (!responseCompleter.isCompleted) {
            responseCompleter.completeError(e);
          }
        },
        onDone: () {
          if (!responseCompleter.isCompleted) {
            responseCompleter
                .complete({'status': 'rejected', 'reason': 'closed'});
          }
        },
      );

      final decision = await responseCompleter.future.timeout(
        const Duration(seconds: 45),
        onTimeout: () => {'status': 'rejected', 'reason': 'timeout'},
      );

      await sub.cancel();

      if (decision['status'] != 'accepted') {
        await socket.close();
        _emitProgress(TransferProgress(
          fileName: fileName,
          state: TransferState.rejected,
          message:
              'گیرنده فایل را رد کرد (${decision['reason'] ?? 'rejected'}).',
        ));
        return;
      }

      stopwatch.start();
      int sentBytes = 0;

      await for (final chunk in file.openRead()) {
        socket.add(chunk);
        sentBytes += chunk.length;

        final seconds = stopwatch.elapsedMilliseconds / 1000.0;
        final speed = seconds > 0 ? (sentBytes / (1024 * 1024)) / seconds : 0.0;

        _emitProgress(TransferProgress(
          fileName: fileName,
          bytesTransferred: sentBytes,
          totalBytes: fileSize,
          speedMBps: speed,
          state: TransferState.transferring,
          message: 'در حال ارسال $fileName...',
        ));
      }

      await socket.flush();
      await socket.close();
      stopwatch.stop();

      _emitProgress(TransferProgress(
        fileName: fileName,
        bytesTransferred: fileSize,
        totalBytes: fileSize,
        state: TransferState.completed,
        message: 'ارسال با موفقیت انجام شد: $fileName',
      ));
    } catch (e) {
      await socket?.close();
      _emitProgress(TransferProgress(
        state: TransferState.error,
        message: 'خطا در ارسال فایل: $e',
      ));
    }
  }

  String _sanitizeFileName(String raw) {
    return raw.replaceAll(RegExp(r'[\\/:*?"<>|]'), '_');
  }

  void dispose() {
    _server?.close();
    _server = null;
    if (!_progressController.isClosed) {
      _progressController.close();
    }
  }
}

Future<bool> showTransferApprovalDialog(
  BuildContext context,
  IncomingTransferRequest request,
) async {
  final sizeMB = (request.fileSize / (1024 * 1024)).toStringAsFixed(2);
  final result = await showDialog<bool>(
    context: context,
    barrierDismissible: false,
    builder: (ctx) => Directionality(
      textDirection: TextDirection.rtl,
      child: AlertDialog(
        backgroundColor: const Color(0xFF1E293B),
        shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(18)),
        title: const Text('درخواست دریافت فایل'),
        content: Column(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text('فرستنده: ${request.senderName}'),
            const SizedBox(height: 6),
            Text('نام فایل: ${request.fileName}'),
            const SizedBox(height: 6),
            Text('حجم: $sizeMB MB'),
            const SizedBox(height: 10),
            Row(
              children: [
                Icon(
                  request.tokenMatched
                      ? Icons.verified_user_rounded
                      : Icons.warning_amber_rounded,
                  size: 18,
                  color: request.tokenMatched
                      ? const Color(0xFF34D399)
                      : Colors.amber,
                ),
                const SizedBox(width: 6),
                Text(
                  request.tokenMatched ? 'توکن سشن QR تایید شد' : 'بدون توکن QR',
                  style: const TextStyle(fontSize: 12, color: Colors.white70),
                ),
              ],
            ),
          ],
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.of(ctx).pop(false),
            child: const Text('رد کردن', style: TextStyle(color: Colors.redAccent)),
          ),
          ElevatedButton(
            style: ElevatedButton.styleFrom(
              backgroundColor: const Color(0xFF38BDF8),
              foregroundColor: const Color(0xFF0F172A),
            ),
            onPressed: () => Navigator.of(ctx).pop(true),
            child: const Text('پذیرفتن'),
          ),
        ],
      ),
    ),
  );
  return result ?? false;
}

class QrMyCodeScreen extends StatefulWidget {
  final String deviceName;
  final int transferPort;
  final TransferService transferService;

  const QrMyCodeScreen({
    super.key,
    required this.deviceName,
    required this.transferService,
    this.transferPort = QrService.defaultTransferPort,
  });

  @override
  State<QrMyCodeScreen> createState() => _QrMyCodeScreenState();
}

class _QrMyCodeScreenState extends State<QrMyCodeScreen> {
  final QrService _qrService = QrService();
  String? _ip;
  String? _payload;
  bool _loading = true;

  @override
  void initState() {
    super.initState();
    _loadQr();
  }

  Future<void> _loadQr() async {
    setState(() => _loading = true);
    final ip = await _qrService.getLocalIpv4();
    if (!mounted) return;

    String? payload;
    if (ip != null) {
      final token = SessionTokenGenerator.generate();
      widget.transferService.setSessionToken(token);
      payload = _qrService.buildConnectPayload(
        deviceName: widget.deviceName,
        ip: ip,
        port: widget.transferPort,
        sessionToken: token,
      );
    }

    setState(() {
      _ip = ip;
      _payload = payload;
      _loading = false;
    });
  }

  @override
  Widget build(BuildContext context) {
    return Directionality(
      textDirection: TextDirection.rtl,
      child: Scaffold(
        backgroundColor: const Color(0xFF0F172A),
        appBar: AppBar(
          backgroundColor: const Color(0xFF1E293B),
          title: const Text('کد QR دریافت فایل'),
          actions: [
            IconButton(
              onPressed: _loadQr,
              icon: const Icon(Icons.refresh_rounded),
              tooltip: 'تولید مجدد کد',
            ),
          ],
        ),
        body: Center(
          child: Padding(
            padding: const EdgeInsets.all(24),
            child: _loading
                ? const CircularProgressIndicator(color: Color(0xFF38BDF8))
                : _payload == null
                    ? Column(
                        mainAxisSize: MainAxisSize.min,
                        children: [
                          const Icon(Icons.wifi_off_rounded,
                              size: 56, color: Colors.amber),
                          const SizedBox(height: 12),
                          const Text(
                            'IP شبکه محلی پیدا نشد. Wi-Fi یا Hotspot را بررسی کنید.',
                            textAlign: TextAlign.center,
                          ),
                          const SizedBox(height: 16),
                          ElevatedButton(
                            onPressed: _loadQr,
                            child: const Text('تلاش مجدد'),
                          ),
                        ],
                      )
                    : Container(
                        padding: const EdgeInsets.all(24),
                        decoration: BoxDecoration(
                          color: const Color(0xFF1E293B),
                          borderRadius: BorderRadius.circular(24),
                          border: Border.all(color: const Color(0xFF334155)),
                        ),
                        child: Column(
                          mainAxisSize: MainAxisSize.min,
                          children: [
                            Container(
                              padding: const EdgeInsets.all(14),
                              decoration: BoxDecoration(
                                color: Colors.white,
                                borderRadius: BorderRadius.circular(18),
                              ),
                              child: QrImageView(
                                data: _payload!,
                                version: QrVersions.auto,
                                size: 230,
                              ),
                            ),
                            const SizedBox(height: 20),
                            Text(
                              widget.deviceName,
                              style: const TextStyle(
                                  fontSize: 18, fontWeight: FontWeight.bold),
                            ),
                            const SizedBox(height: 6),
                            Text(
                              'IP: $_ip  |  Port: ${widget.transferPort}',
                              style: const TextStyle(
                                  color: Color(0xFF38BDF8), fontSize: 13),
                            ),
                            const SizedBox(height: 12),
                            const Text(
                              'با اسکن این کد، توکن موقت انتقال ساخته می‌شود و گیرنده باید درخواست را تایید کند.',
                              textAlign: TextAlign.center,
                              style: TextStyle(
                                  color: Colors.white70, fontSize: 13),
                            ),
                          ],
                        ),
                      ),
          ),
        ),
      ),
    );
  }
}

class QrScannerScreen extends StatefulWidget {
  const QrScannerScreen({super.key});

  @override
  State<QrScannerScreen> createState() => _QrScannerScreenState();
}

class _QrScannerScreenState extends State<QrScannerScreen> {
  final MobileScannerController _controller = MobileScannerController(
    detectionSpeed: DetectionSpeed.normal,
    facing: CameraFacing.back,
  );
  final QrService _qrService = QrService();
  bool _handled = false;
  bool _torchOn = false;

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  void _onDetect(BarcodeCapture capture) {
    if (_handled) return;
    for (final barcode in capture.barcodes) {
      final raw = barcode.rawValue;
      if (raw == null) continue;
      final peer = _qrService.parseConnectPayload(raw);
      if (peer != null) {
        _handled = true;
        Navigator.of(context).pop(peer);
        return;
      }
    }
    ScaffoldMessenger.of(context).showSnackBar(
      const SnackBar(content: Text('این QR Code متعلق به NQ Share نیست.')),
    );
  }

  @override
  Widget build(BuildContext context) {
    return Directionality(
      textDirection: TextDirection.rtl,
      child: Scaffold(
        backgroundColor: Colors.black,
        appBar: AppBar(
          backgroundColor: const Color(0xFF1E293B),
          title: const Text('اسکن QR برای اتصال'),
          actions: [
            IconButton(
              onPressed: () async {
                await _controller.toggleTorch();
                if (mounted) setState(() => _torchOn = !_torchOn);
              },
              icon: Icon(
                _torchOn ? Icons.flash_on_rounded : Icons.flash_off_rounded,
              ),
              tooltip: 'چراغ‌قوه',
            ),
          ],
        ),
        body: Stack(
          children: [
            MobileScanner(
              controller: _controller,
              onDetect: _onDetect,
            ),
            Center(
              child: Container(
                width: 250,
                height: 250,
                decoration: BoxDecoration(
                  border: Border.all(color: const Color(0xFF38BDF8), width: 3),
                  borderRadius: BorderRadius.circular(24),
                ),
              ),
            ),
            const Positioned(
              bottom: 36,
              left: 24,
              right: 24,
              child: Text(
                'کد QR گوشی گیرنده را داخل کادر قرار دهید',
                textAlign: TextAlign.center,
                style: TextStyle(
                  color: Colors.white,
                  backgroundColor: Colors.black54,
                  fontSize: 14,
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class HomeScreen extends StatefulWidget {
  const HomeScreen({super.key});

  @override
  State<HomeScreen> createState() => _HomeScreenState();
}

class _HomeScreenState extends State<HomeScreen> {
  final DiscoveryService _discovery = DiscoveryService();
  final TransferService _transfer = TransferService();
  String _deviceName = 'NQ Device';

  @override
  void initState() {
    super.initState();
    _transfer.onApprovalRequested = (request) async {
      if (!mounted) return false;
      return showTransferApprovalDialog(context, request);
    };
    _initServices();
  }

  Future<void> _initServices() async {
    final info = DeviceInfoPlugin();
    if (Platform.isAndroid) {
      final android = await info.androidInfo;
      _deviceName = '${android.manufacturer} ${android.model}';
    } else if (Platform.isIOS) {
      final ios = await info.iosInfo;
      _deviceName = ios.name;
    } else {
      _deviceName = Platform.localHostname;
    }

    if (mounted) setState(() {});
    await _transfer.startReceiver();
    await _discovery.start(_deviceName);
  }

  Future<void> _openMyQr() async {
    await Navigator.of(context).push(
      MaterialPageRoute(
        builder: (_) => QrMyCodeScreen(
          deviceName: _deviceName,
          transferService: _transfer,
          transferPort: TransferService.port,
        ),
      ),
    );
  }

  Future<void> _scanAndSend() async {
    if (Platform.isAndroid || Platform.isIOS) {
      final camStatus = await Permission.camera.request();
      if (!camStatus.isGranted) {
        if (!mounted) return;
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(content: Text('مجوز دوربین برای اسکن QR لازم است.')),
        );
        return;
      }
    }

    if (!mounted) return;
    final peer = await Navigator.of(context).push<PeerDevice>(
      MaterialPageRoute(builder: (_) => const QrScannerScreen()),
    );
    if (peer == null || !mounted) return;

    ScaffoldMessenger.of(context).showSnackBar(
      SnackBar(content: Text('متصل شد به ${peer.name} (${peer.ip})')),
    );
    await _pickAndSend(peer);
  }

  Future<void> _pickAndSend(PeerDevice peer) async {
    final result = await FilePicker.platform.pickFiles();
    if (result == null || result.files.single.path == null) return;

    final file = File(result.files.single.path!);
    final fileName = result.files.single.name;
    await _transfer.sendFile(
      targetIp: peer.ip,
      targetPort: peer.port,
      senderName: _deviceName,
      file: file,
      fileName: fileName,
      sessionToken: peer.sessionToken,
    );
  }

  @override
  void dispose() {
    _discovery.dispose();
    _transfer.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Directionality(
      textDirection: TextDirection.rtl,
      child: Scaffold(
        backgroundColor: const Color(0xFF0F172A),
        appBar: AppBar(
          backgroundColor: const Color(0xFF1E293B),
          elevation: 0,
          title: const Row(
            children: [
              Icon(Icons.bolt_rounded, color: Color(0xFF38BDF8), size: 28),
              SizedBox(width: 8),
              Text('NQ Share', style: TextStyle(fontWeight: FontWeight.bold)),
            ],
          ),
          actions: [
            IconButton(
              onPressed: _openMyQr,
              icon: const Icon(Icons.qr_code_2_rounded),
              tooltip: 'QR من',
            ),
            IconButton(
              onPressed: _scanAndSend,
              icon: const Icon(Icons.qr_code_scanner_rounded),
              tooltip: 'اسکن QR',
            ),
          ],
        ),
        body: Padding(
          padding: const EdgeInsets.all(16),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              StreamBuilder<TransferProgress>(
                stream: _transfer.progressStream,
                initialData: const TransferProgress(),
                builder: (context, snapshot) {
                  final prog = snapshot.data ?? const TransferProgress();
                  return Container(
                    padding: const EdgeInsets.all(16),
                    decoration: BoxDecoration(
                      color: const Color(0xFF1E293B),
                      borderRadius: BorderRadius.circular(16),
                      border: Border.all(color: const Color(0xFF334155)),
                    ),
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Row(
                          mainAxisAlignment: MainAxisAlignment.spaceBetween,
                          children: [
                            Expanded(
                              child: Text(
                                prog.message,
                                style: const TextStyle(
                                    fontSize: 14, fontWeight: FontWeight.w600),
                                overflow: TextOverflow.ellipsis,
                              ),
                            ),
                            if (prog.state == TransferState.transferring)
                              Text(
                                '${prog.speedMBps.toStringAsFixed(1)} MB/s',
                                style: const TextStyle(
                                  color: Color(0xFF38BDF8),
                                  fontWeight: FontWeight.bold,
                                ),
                              ),
                          ],
                        ),
                        const SizedBox(height: 12),
                        ClipRRect(
                          borderRadius: BorderRadius.circular(8),
                          child: LinearProgressIndicator(
                            value: prog.state == TransferState.idle
                                ? 0
                                : prog.ratio,
                            minHeight: 8,
                            backgroundColor: const Color(0xFF0F172A),
                            valueColor: const AlwaysStoppedAnimation(
                                Color(0xFF38BDF8)),
                          ),
                        ),
                        const SizedBox(height: 8),
                        Text(
                          '${(prog.ratio * 100).toStringAsFixed(1)}%',
                          style: const TextStyle(
                              color: Colors.white60, fontSize: 12),
                        ),
                      ],
                    ),
                  );
                },
              ),
              const SizedBox(height: 24),
              const Text(
                'دستگاه‌های نزدیک در شبکه',
                style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
              ),
              const SizedBox(height: 12),
              Expanded(
                child: StreamBuilder<List<PeerDevice>>(
                  stream: _discovery.peersStream,
                  initialData: const [],
                  builder: (context, snapshot) {
                    final peers = snapshot.data ?? const [];
                    if (peers.isEmpty) {
                      return const Center(
                        child: Column(
                          mainAxisAlignment: MainAxisAlignment.center,
                          children: [
                            Icon(Icons.radar_rounded,
                                size: 64, color: Color(0xFF38BDF8)),
                            SizedBox(height: 12),
                            Text(
                              'در حال جستجو یا آماده اسکن QR...',
                              style: TextStyle(color: Colors.white60),
                            ),
                          ],
                        ),
                      );
                    }
                    return ListView.separated(
                      itemCount: peers.length,
                      separatorBuilder: (_, __) => const SizedBox(height: 10),
                      itemBuilder: (context, index) {
                        final peer = peers[index];
                        return ListTile(
                          tileColor: const Color(0xFF1E293B),
                          shape: RoundedRectangleBorder(
                            borderRadius: BorderRadius.circular(14),
                          ),
                          leading: const CircleAvatar(
                            backgroundColor: Color(0xFF0284C7),
                            child: Icon(Icons.smartphone_rounded,
                                color: Colors.white),
                          ),
                          title: Text(peer.name,
                              style:
                                  const TextStyle(fontWeight: FontWeight.bold)),
                          subtitle: Text(peer.ip,
                              style: const TextStyle(color: Colors.white54)),
                          trailing: ElevatedButton.icon(
                            style: ElevatedButton.styleFrom(
                              backgroundColor: const Color(0xFF38BDF8),
                              foregroundColor: const Color(0xFF0F172A),
                            ),
                            onPressed: () => _pickAndSend(peer),
                            icon: const Icon(Icons.send_rounded, size: 18),
                            label: const Text('ارسال'),
                          ),
                        );
                      },
                    );
                  },
                ),
              ),
            ],
          ),
        ),
      ),
    );
  }
}
