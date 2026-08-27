using System.Collections.Concurrent;
using System.Net.Sockets;

namespace SocketChat;

public static class SessaoChat
{
    private const string ComandoSair = "/quit";
    private const string ComandoListarPeers = "/list";
    private const string ComandoConectar = "/connect";
    private const string ComandoMensagemPrivada = "/msg";

    private static readonly ConcurrentDictionary<int, PeerConectado> PeersConectados = new();

    public static async Task ExecutarAsync(int minhaPorta, string meuNome, IEnumerable<int> portasDosAmiguinhos, CancellationToken tokenCancelamento)
    {
        using var ctsSessao = CancellationTokenSource.CreateLinkedTokenSource(tokenCancelamento);
        using var listener = Conexao.CriarListener(minhaPorta);

        _ = Task.Run(() => LoopAceitacaoAsync(listener, minhaPorta, meuNome, ctsSessao.Token), ctsSessao.Token);

        foreach (var porta in portasDosAmiguinhos)
        {
            _ = Task.Run(() => ConectarAoPeerAsync(porta, minhaPorta, meuNome, ctsSessao.Token), ctsSessao.Token);
        }

        await LoopEnvioAsync(minhaPorta, meuNome, ctsSessao);

        ctsSessao.Cancel();
        await DesconectarTodosAsync(meuNome, minhaPorta);

        try
        {
            listener.Close();
        }
        catch { }

        Console.WriteLine("Sessão finalizada.");
    }

    private static async Task LoopAceitacaoAsync(Socket listener, int minhaPorta, string meuNome, CancellationToken tokenCancelamento)
    {
        while (!tokenCancelamento.IsCancellationRequested)
        {
            try
            {
                var socketEntrada = await listener.AcceptAsync(tokenCancelamento);
                socketEntrada.NoDelay = true;
                _ = Task.Run(() => LidarComHandshakeERegistrarAsync(socketEntrada, minhaPorta, meuNome, tokenCancelamento), tokenCancelamento);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                if (!tokenCancelamento.IsCancellationRequested)
                {
                    Console.Error.WriteLine($"[Erro ao aceitar conexão: {ex.Message}]");
                }
            }
        }
    }

    public static async Task ConectarAoPeerAsync(int portaDoAmiguinho, int minhaPorta, string meuNome, CancellationToken tokenCancelamento)
    {
        if (portaDoAmiguinho == minhaPorta || PeersConectados.ContainsKey(portaDoAmiguinho))
            return;

        try
        {
            var socket = await Conexao.ConectarAsync(portaDoAmiguinho, tokenCancelamento);
            await LidarComHandshakeERegistrarAsync(socket, minhaPorta, meuNome, tokenCancelamento);
        }
        catch (Exception ex)
        {
            if (!tokenCancelamento.IsCancellationRequested)
            {
                Console.WriteLine($"[Falha ao conectar na porta {portaDoAmiguinho}: {ex.Message}]");
            }
        }
    }

    private static async Task LidarComHandshakeERegistrarAsync(
        Socket socket,
        int minhaPorta,
        string meuNome,
        CancellationToken tokenCancelamento = default)
    {
        var ctsPeer = CancellationTokenSource.CreateLinkedTokenSource(tokenCancelamento);
        try
        {
            var handshakeSaida = new Mensagem
            {
                Tipo = TipoMensagem.Handshake,
                NomeRemetente = meuNome,
                PortaEscutaRemetente = minhaPorta,
                Peers = PeersConectados.Values.Select(p => p.ParaInfo()).ToList()
            };

            await Frames.EscreverMensagemAsync(socket, handshakeSaida, ctsPeer.Token);

            var handshakeEntrada = await Frames.LerMensagemAsync(socket, ctsPeer.Token);
            if (handshakeEntrada is null || handshakeEntrada.Tipo != TipoMensagem.Handshake)
            {
                socket.Dispose();
                return;
            }

            var portaRemota = handshakeEntrada.PortaEscutaRemetente;
            
            if (portaRemota == minhaPorta)
            {
                socket.Dispose();
                return;
            }

            var peer = new PeerConectado()
            {
                Socket = socket,
                Host = Convencoes.IP_PADRAO,
                PortaDeEscuta = portaRemota,
                Nome = handshakeEntrada.NomeRemetente,
                CancellationToken = ctsPeer
            };

            if (!PeersConectados.TryAdd(portaRemota, peer))
            {
                socket.Dispose();
                ctsPeer.Dispose();
                return;
            }

            Console.WriteLine($"\n[+] Conectado a '{peer.Nome}' (Porta {portaRemota}). Total de peers: {PeersConectados.Count}");

            if (handshakeEntrada.Peers is not null)
            {
                foreach (var descoberto in handshakeEntrada.Peers)
                {
                    if (descoberto.Porta != minhaPorta && !PeersConectados.ContainsKey(descoberto.Porta))
                    {
                        _ = Task.Run(() => ConectarAoPeerAsync(descoberto.Porta, minhaPorta, meuNome, tokenCancelamento), tokenCancelamento);
                    }
                }
            }

            await LoopRecebimentoAsync(peer, minhaPorta, meuNome);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            if (!tokenCancelamento.IsCancellationRequested)
            {
                Console.Error.WriteLine($"[Erro no handshake/sessão com peer: {ex.Message}]");
            }
        }
        finally
        {
            ctsPeer.Cancel();
            ctsPeer.Dispose();
        }
    }

    private static async Task LoopRecebimentoAsync(PeerConectado peer, int minhaPorta, string meuNome)
    {
        try
        {
            while (!peer.CancellationToken.IsCancellationRequested)
            {
                var mensagem = await Frames.LerMensagemAsync(peer.Socket, peer.CancellationToken.Token);
                if (mensagem is null)
                    break;

                switch (mensagem.Tipo)
                {
                    case TipoMensagem.Chat:
                        Console.WriteLine($"\n[{mensagem.NomeRemetente}]: {mensagem.Conteudo}");
                        break;

                    case TipoMensagem.PeerList:
                        if (mensagem.Peers is not null)
                        {
                            foreach (var p in mensagem.Peers)
                            {
                                if (p.Porta != minhaPorta && !PeersConectados.ContainsKey(p.Porta))
                                {
                                    _ = Task.Run(() => ConectarAoPeerAsync(p.Porta, minhaPorta, meuNome, peer.CancellationToken.Token));
                                }
                            }
                        }
                        break;

                    case TipoMensagem.Disconnect:
                        Console.WriteLine($"\n[-] '{peer.Nome}' saiu da conversa.");
                        return;
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception) { }
        finally
        {
            PeersConectados.TryRemove(peer.PortaDeEscuta, out _);
            try
            {
                peer.Socket.Shutdown(SocketShutdown.Both);
            }
            catch { }
            peer.Socket.Dispose();

            Console.WriteLine($"\n[-] Desconectado de '{peer.Nome}' (Porta {peer.PortaDeEscuta}). Peers ativos: {PeersConectados.Count}");
        }
    }

    private static async Task LoopEnvioAsync(int minhaPorta, string meuNome, CancellationTokenSource ctsSessao)
    {
        try
        {
            while (!ctsSessao.IsCancellationRequested)
            {
                var linha = await Task.Run(Console.ReadLine);

                if (linha is null)
                {
                    await Task.Delay(100);
                    continue;
                }

                linha = linha.Trim();
                if (linha.Length == 0)
                    continue;

                if (linha.Equals(ComandoSair, StringComparison.OrdinalIgnoreCase))
                    return;

                if (linha.Equals(ComandoListarPeers, StringComparison.OrdinalIgnoreCase))
                {
                    ImprimirPeers(meuNome, minhaPorta);
                    continue;
                }

                if (linha.StartsWith(ComandoConectar, StringComparison.OrdinalIgnoreCase))
                {
                    var partes = linha.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                    
                    if (partes.Length == 2 && int.TryParse(partes[1], out var portaAlvo))
                    {
                        _ = Task.Run(() => ConectarAoPeerAsync(portaAlvo, minhaPorta, meuNome, ctsSessao.Token));
                    }
                    else
                    {
                        Console.WriteLine("Uso: /connect <porta>");
                    }
                    continue;
                }

                if (linha.StartsWith(ComandoMensagemPrivada, StringComparison.OrdinalIgnoreCase))
                {
                    var partes = linha.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
                    if (partes.Length == 3)
                    {
                        var apelidoDestino = partes[1];
                        var textoMsg = partes[2];
                        
                        var peerDestino = PeersConectados.Values.FirstOrDefault(p => p.Nome.Equals(apelidoDestino, StringComparison.OrdinalIgnoreCase));
                        if (peerDestino != null)
                        {
                            var mensagemPrivada = new Mensagem
                            {
                                Tipo = TipoMensagem.Chat,
                                NomeRemetente = meuNome + " (privado)",
                                PortaEscutaRemetente = minhaPorta,
                                Conteudo = textoMsg
                            };
                            
                            try
                            {
                                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ctsSessao.Token);
                                cts.CancelAfter(TimeSpan.FromSeconds(5));
                                await Frames.EscreverMensagemAsync(peerDestino.Socket, mensagemPrivada, cts.Token);
                                Console.WriteLine($"\n[Mensagem privada para {apelidoDestino} enviada]");
                            }
                            catch
                            {
                                Console.WriteLine($"[Aviso] Falha ao enviar mensagem privada. O peer '{apelidoDestino}' pode estar travado e será desconectado.");
                                peerDestino.Socket.Close();
                            }
                        }
                        else
                        {
                            Console.WriteLine($"[Erro] Participante '{apelidoDestino}' não encontrado.");
                        }
                    }
                    else
                    {
                        Console.WriteLine("Uso: /msg <apelido> <texto>");
                    }
                    continue;
                }

                var mensagemChat = new Mensagem
                {
                    Tipo = TipoMensagem.Chat,
                    NomeRemetente = meuNome,
                    PortaEscutaRemetente = minhaPorta,
                    Conteudo = linha
                };

                await TransmitirMensagemAsync(mensagemChat, ctsSessao.Token);
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[Erro no envio: {ex.Message}]");
        }
    }

    private static async Task TransmitirMensagemAsync(Mensagem mensagem, CancellationToken tokenCancelamento)
    {
        var peersAtuais = PeersConectados.Values.ToList();
        if (peersAtuais.Count == 0)
        {
            Console.WriteLine("[Nenhum peer conectado no momento. Use /list ou /connect]");
            return;
        }

        var tarefasDeEnvio = peersAtuais.Select(async peer =>
        {
            try
            {
                using var cts = CancellationTokenSource.CreateLinkedTokenSource(tokenCancelamento);
                cts.CancelAfter(TimeSpan.FromSeconds(5));
                await Frames.EscreverMensagemAsync(peer.Socket, mensagem, cts.Token);
            }
            catch (Exception)
            {
                peer.Socket.Close();
                Console.WriteLine($"\n[Aviso] Peer '{peer.Nome}' estava muito lento/travado e foi desconectado para não travar a malha.");
            }
        });

        await Task.WhenAll(tarefasDeEnvio);
    }

    private static async Task DesconectarTodosAsync(string meuNome, int minhaPorta)
    {
        var mensagemDesconexao = new Mensagem
        {
            Tipo = TipoMensagem.Disconnect,
            NomeRemetente = meuNome,
            PortaEscutaRemetente = minhaPorta
        };

        var peersAtuais = PeersConectados.Values.ToList();
        var tarefas = peersAtuais.Select(async peer =>
        {
            try
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
                await Frames.EscreverMensagemAsync(peer.Socket, mensagemDesconexao, cts.Token);
                peer.Socket.Shutdown(SocketShutdown.Both);
            }
            catch { }
            finally
            {
                peer.Socket.Dispose();
            }
        });

        await Task.WhenAll(tarefas);
        PeersConectados.Clear();
    }

    private static void ImprimirPeers(string meuNome, int minhaPorta)
    {
        Console.WriteLine($"\n--- Peers Conectados (Você: {meuNome} @ porta {minhaPorta}) ---");
        var peersAtuais = PeersConectados.Values.ToList();
        if (peersAtuais.Count == 0)
        {
            Console.WriteLine("  Nenhum peer conectado.");
        }
        else
        {
            foreach (var p in peersAtuais)
            {
                Console.WriteLine($"  - {p.Nome} (Porta {p.PortaDeEscuta})");
            }
        }
        Console.WriteLine($"Total: {peersAtuais.Count} conexões diretas.\n");
    }
}