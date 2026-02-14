using System.Net.Sockets;
using Modbus.Device;
using VMS_Controller.Models;
using System.IO;

namespace VMS_Controller.Services
{
    public class ModbusService : IDisposable
    {
        private TcpClient? tcpClient;
        private IModbusMaster? modbusMaster;
        private string ipAddress = string.Empty;
        private int port;
        private bool isConnected;

        // Çakışmaları önlemek için kilit
        private readonly SemaphoreSlim _lock = new SemaphoreSlim(1, 1);

        public event EventHandler<string>? LogMessage;
        public bool IsConnected => isConnected && tcpClient != null && tcpClient.Connected;

        public async Task<bool> ConnectAsync(string ip, int tcpPort)
        {
            await _lock.WaitAsync();
            try
            {
                CleanUpResources();

                ipAddress = ip;
                port = tcpPort;

                tcpClient = new TcpClient
                {
                    // Timeout sürelerini artırdık (8 saniye)
                    SendTimeout = 8000,
                    ReceiveTimeout = 8000
                };

                await tcpClient.ConnectAsync(ip, tcpPort);

                var stream = tcpClient.GetStream();
                stream.ReadTimeout = 8000;
                stream.WriteTimeout = 8000;

                modbusMaster = ModbusIpMaster.CreateIp(tcpClient);
                modbusMaster.Transport.Retries = 3; // Deneme sayısını artırdık
                modbusMaster.Transport.ReadTimeout = 8000;
                modbusMaster.Transport.WriteTimeout = 8000;

                isConnected = true;
                Log($"Bağlandı: {ip}:{tcpPort}");
                return true;
            }
            catch (Exception ex)
            {
                Log($"Bağlantı hatası: {ex.Message}");
                isConnected = false;
                return false;
            }
            finally
            {
                _lock.Release();
            }
        }

        public void Disconnect()
        {
            try
            {
                // Kilit beklemeye çalış, alamazsan da kapat
                if (!_lock.Wait(500)) { }
                CleanUpResources();
            }
            catch { }
            finally
            {
                if (_lock.CurrentCount == 0) _lock.Release();
            }
        }

        private void CleanUpResources()
        {
            try
            {
                modbusMaster?.Dispose();
                tcpClient?.Close();
                tcpClient?.Dispose();
            }
            catch { }
            isConnected = false;
            Log("Bağlantı kapatıldı.");
        }

        // Otomatik Yeniden Bağlanma Mekanizması
        private async Task EnsureConnectionAsync()
        {
            if (!IsConnected || (tcpClient != null && !tcpClient.Connected))
            {
                Log("Bağlantı koptu, yeniden bağlanılıyor...");
                CleanUpResources();

                // IP ve Port daha önce set edilmiş olmalı
                if (!string.IsNullOrEmpty(ipAddress) && port > 0)
                {
                    await Task.Delay(1000); // Cihaza nefes aldır

                    tcpClient = new TcpClient { SendTimeout = 8000, ReceiveTimeout = 8000 };
                    await tcpClient.ConnectAsync(ipAddress, port);

                    var stream = tcpClient.GetStream();
                    stream.ReadTimeout = 8000;

                    modbusMaster = ModbusIpMaster.CreateIp(tcpClient);
                    modbusMaster.Transport.Retries = 3;
                    modbusMaster.Transport.ReadTimeout = 8000;

                    isConnected = true;
                    Log("Yeniden bağlantı başarılı.");
                }
                else
                {
                    throw new Exception("Yeniden bağlanılamadı: IP/Port eksik.");
                }
            }
        }

        // FC3: Read Holding Registers
        public async Task<ushort[]> ReadHoldingRegistersAsync(ushort startAddress, ushort count)
        {
            await _lock.WaitAsync();
            try
            {
                await EnsureConnectionAsync();
                return await modbusMaster!.ReadHoldingRegistersAsync(VmsConstants.MODBUS_SLAVE_ID, startAddress, count);
            }
            finally { _lock.Release(); }
        }

        // FC6: Write Single Register
        public async Task WriteSingleRegisterAsync(ushort address, ushort value)
        {
            await _lock.WaitAsync();
            try
            {
                await EnsureConnectionAsync();
                await modbusMaster!.WriteSingleRegisterAsync(VmsConstants.MODBUS_SLAVE_ID, address, value);
            }
            finally { _lock.Release(); }
        }

        // FC20: Read File Record (GÜVENLİ & RETRY MODU)
        public async Task<ushort[]> ReadFileRecordAsync(ushort fileNo, ushort recordNo, ushort recordCount)
        {
            // Paket boyutunu KÜÇÜLTTÜK: 32 Register (64 Byte)
            // Bu sayede cihazın buffer'ı dolmaz ve timeout yemezsiniz.
            const int MAX_CHUNK = 32;

            ushort[] result = new ushort[recordCount];

            for (int i = 0; i < recordCount; i += MAX_CHUNK)
            {
                int currentChunkSize = Math.Min(MAX_CHUNK, recordCount - i);
                ushort currentRec = (ushort)(recordNo + i);
                ushort currentFile = fileNo;

                while (currentRec >= 2048)
                {
                    currentRec -= 2048;
                    currentFile++;
                }

                ushort[] chunk = await ReadFileRecordChunkWithRetryAsync(currentFile, currentRec, (ushort)currentChunkSize);
                Array.Copy(chunk, 0, result, i, chunk.Length);
            }

            return result;
        }

        // Retry mekanizmalı okuma
        private async Task<ushort[]> ReadFileRecordChunkWithRetryAsync(ushort fileNo, ushort recordNo, ushort count)
        {
            int retry = 0;
            while (retry < 3)
            {
                await _lock.WaitAsync();
                try
                {
                    await EnsureConnectionAsync();

                    var stream = tcpClient!.GetStream();

                    // -- REQUEST --
                    byte byteCount = 7;
                    List<byte> request = new List<byte>();
                    ushort tId = (ushort)DateTime.Now.Ticks; // Random ID
                    request.Add((byte)(tId >> 8)); request.Add((byte)(tId & 0xFF));
                    request.Add(0); request.Add(0);
                    request.Add((byte)((byteCount + 2) >> 8)); request.Add((byte)((byteCount + 2) & 0xFF));
                    request.Add(VmsConstants.MODBUS_SLAVE_ID);
                    request.Add(0x14); // FC20
                    request.Add(byteCount);
                    request.Add(0x06);
                    request.Add((byte)(fileNo >> 8)); request.Add((byte)(fileNo & 0xFF));
                    request.Add((byte)(recordNo >> 8)); request.Add((byte)(recordNo & 0xFF));
                    request.Add((byte)(count >> 8)); request.Add((byte)(count & 0xFF));

                    await stream.WriteAsync(request.ToArray(), 0, request.Count);
                    await stream.FlushAsync();

                    // -- RESPONSE --
                    byte[] header = new byte[9];
                    await ReadExactAsync(stream, header, 9); // Header oku

                    if (header[7] > 0x80)
                    {
                        int exCode = stream.ReadByte();
                        throw new Exception($"Modbus Error: FC={header[7]:X2}, Code={exCode}");
                    }

                    int dataLen = header[8];
                    if (dataLen < 2) throw new Exception("Yanıt boş");

                    byte[] data = new byte[dataLen];
                    await ReadExactAsync(stream, data, dataLen);

                    int actualBytes = data[0];
                    ushort[] values = new ushort[actualBytes / 2];
                    for (int k = 0; k < values.Length; k++)
                    {
                        values[k] = (ushort)((data[2 + k * 2] << 8) | data[2 + k * 2 + 1]);
                    }

                    return values; // Başarılı olursa dön
                }
                catch (Exception ex)
                {
                    retry++;
                    Log($"Okuma hatası (Deneme {retry}/3): {ex.Message}");

                    // Bağlantıyı resetle ki sonraki deneme temiz olsun
                    CleanUpResources();

                    if (retry >= 3) throw; // 3 kere denedi olmadıysa hata fırlat

                    await Task.Delay(1000); // Yeniden denemeden önce bekle
                }
                finally
                {
                    _lock.Release();
                }
            }
            return new ushort[0];
        }

        // FC21: Write File Record
        public async Task WriteFileRecordAsync(ushort fileNo, ushort recordNo, ushort[] records)
        {
            const int MAX_CHUNK = 32; // Yazarken de küçük paketler kullanalım
            for (int i = 0; i < records.Length; i += MAX_CHUNK)
            {
                int chunkSize = Math.Min(MAX_CHUNK, records.Length - i);
                ushort currentRec = (ushort)(recordNo + i);
                ushort currentFile = fileNo;

                while (currentRec >= 2048) { currentRec -= 2048; currentFile++; }

                ushort[] chunkData = new ushort[chunkSize];
                Array.Copy(records, i, chunkData, 0, chunkSize);

                await WriteFileRecordChunkSync(currentFile, currentRec, chunkData);
            }
        }

        private async Task WriteFileRecordChunkSync(ushort fileNo, ushort recordNo, ushort[] data)
        {
            await _lock.WaitAsync();
            try
            {
                await EnsureConnectionAsync();

                var stream = tcpClient!.GetStream();
                byte byteCount = (byte)(7 + data.Length * 2);
                List<byte> request = new List<byte>();

                request.Add(0); request.Add(0); // TID (Basit tutalım)
                request.Add(0); request.Add(0);
                request.Add((byte)((byteCount + 2) >> 8)); request.Add((byte)((byteCount + 2) & 0xFF));
                request.Add(VmsConstants.MODBUS_SLAVE_ID);
                request.Add(0x15); // FC21
                request.Add(byteCount);
                request.Add(0x06);
                request.Add((byte)(fileNo >> 8)); request.Add((byte)(fileNo & 0xFF));
                request.Add((byte)(recordNo >> 8)); request.Add((byte)(recordNo & 0xFF));
                request.Add((byte)(data.Length >> 8)); request.Add((byte)(data.Length & 0xFF));

                foreach (var w in data)
                {
                    request.Add((byte)(w >> 8)); request.Add((byte)(w & 0xFF));
                }

                await stream.WriteAsync(request.ToArray(), 0, request.Count);

                byte[] respHeader = new byte[8];
                await ReadExactAsync(stream, respHeader, 8);

                int len = (respHeader[4] << 8) | respHeader[5];
                int remaining = len - 2;
                if (remaining > 0)
                {
                    byte[] dump = new byte[remaining];
                    await ReadExactAsync(stream, dump, remaining);
                }
            }
            finally
            {
                _lock.Release();
            }
        }

        private async Task ReadExactAsync(NetworkStream stream, byte[] buffer, int size)
        {
            int read = 0;
            // Basit timeout kontrolü
            var cts = new CancellationTokenSource(8000);

            while (read < size)
            {
                int r = await stream.ReadAsync(buffer, read, size - read, cts.Token);
                if (r == 0) throw new IOException("Bağlantı kesildi (0 byte okundu).");
                read += r;
            }
        }

        public async Task EraseFileAsync(ushort fileNo)
        {
            Log($"Siliniyor: Dosya {fileNo}...");
            await WriteSingleRegisterAsync(VmsConstants.REG_ERASE_FILE_NO, fileNo);
            await WriteSingleRegisterAsync(VmsConstants.REG_ERASE_COMMAND, VmsConstants.ERASE_COMMAND_VALUE);
            await Task.Delay(500);
        }

        private void Log(string msg) => LogMessage?.Invoke(this, $"[Modbus] {msg}");
        public void Dispose() => Disconnect();
    }
}