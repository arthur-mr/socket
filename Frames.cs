using System.Buffers.Binary;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;

namespace SocketChat;

public static class Frames
{
    public const int MaxFrameSize = 64 * 1024;

    public static async Task EscreverMensagemAsync(Socket socket, Mensagem mensagem, CancellationToken cancellationToken = default)
    {
        var json = JsonSerializer.Serialize(mensagem);
        var bytes = Encoding.UTF8.GetBytes(json);
        await EscreverAsync(socket, bytes, cancellationToken);
    }

    public static async Task<Mensagem?> LerMensagemAsync(Socket socket, CancellationToken cancellationToken = default)
    {
        var bytes = await LerAsync(socket, cancellationToken);
        if (bytes is null || bytes.Length == 0)
            return null;

        return JsonSerializer.Deserialize<Mensagem>(Encoding.UTF8.GetString(bytes));
    }

    public static async Task EscreverAsync(Socket socket, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken = default)
    {
        if (payload.Length > MaxFrameSize)
            throw new ArgumentException($"Payload de {payload.Length} bytes excede o limite.");

        var header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, payload.Length);

        await EnviarTudoAsync(socket, header, cancellationToken);
        await EnviarTudoAsync(socket, payload, cancellationToken);
    }

    public static async Task<byte[]?> LerAsync(Socket socket, CancellationToken cancellationToken = default)
    {
        var header = new byte[4];
        if (!await LerExatamenteAsync(socket, header, cancellationToken))
            return null;

        var tamanho = BinaryPrimitives.ReadInt32BigEndian(header);
        if (tamanho < 0 || tamanho > MaxFrameSize)
            throw new InvalidDataException($"Tamanho de frame inválido: {tamanho}");

        if (tamanho == 0)
            return [];

        var payload = new byte[tamanho];
        if (!await LerExatamenteAsync(socket, payload, cancellationToken))
            throw new EndOfStreamException("Conexão fechada no meio de um frame.");

        return payload;
    }

    private static async Task EnviarTudoAsync(Socket socket, ReadOnlyMemory<byte> dados, CancellationToken cancellationToken)
    {
        var enviados = 0;
        while (enviados < dados.Length)
        {
            var n = await socket.SendAsync(dados[enviados..], SocketFlags.None, cancellationToken);
            if (n == 0)
                throw new SocketException((int)SocketError.ConnectionReset);
            enviados += n;
        }
    }

    private static async Task<bool> LerExatamenteAsync(Socket socket, Memory<byte> destino, CancellationToken cancellationToken)
    {
        var lidos = 0;
        while (lidos < destino.Length)
        {
            var n = await socket.ReceiveAsync(destino[lidos..], SocketFlags.None, cancellationToken);
            if (n == 0)
            {
                if (lidos == 0)
                    return false;

                throw new EndOfStreamException(
                    $"Faltando {destino.Length - lidos} bytes do frame.");
            }
            lidos += n;
        }
        return true;
    }
}
