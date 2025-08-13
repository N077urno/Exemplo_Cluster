import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

// Classe que representa um nó do cluster
class NoCluster {
    private String id;
    private boolean ativo;
    private AtomicInteger requisicoesPendentes;
    private int capacidadeMaxima;
    private Random random;

    public NoCluster(String id, int capacidadeMaxima) {
        this.id = id;
        this.ativo = true;
        this.requisicoesPendentes = new AtomicInteger(0);
        this.capacidadeMaxima = capacidadeMaxima;
        this.random = new Random();
    }

    public String getId() { return id; }
    public boolean isAtivo() { return ativo; }
    public int getRequisicoesPendentes() { return requisicoesPendentes.get(); }
    public int getCapacidadeMaxima() { return capacidadeMaxima; }

    public void setAtivo(boolean ativo) { this.ativo = ativo; }

    // Simula o processamento de uma requisição
    public CompletableFuture<String> processarRequisicao(String requisicao) {
        if (!ativo || requisicoesPendentes.get() >= capacidadeMaxima) {
            return CompletableFuture.completedFuture("ERRO: Nó " + id + " indisponível");
        }

        requisicoesPendentes.incrementAndGet();

        return CompletableFuture.supplyAsync(() -> {
            try {
                // Simula tempo de processamento (500ms a 2s)
                int tempoProcessamento = 500 + random.nextInt(1500);
                Thread.sleep(tempoProcessamento);

                String resposta = "Nó " + id + " processou: " + requisicao +
                                " (tempo: " + tempoProcessamento + "ms)";
                return resposta;

            } catch (InterruptedException e) {
                return "ERRO: Processamento interrompido no nó " + id;
            } finally {
                requisicoesPendentes.decrementAndGet();
            }
        });
    }

    public double getCargaAtual() {
        return (double) requisicoesPendentes.get() / capacidadeMaxima;
    }
}

// Balanceador de carga
class BalanceadorCarga {
    private List<NoCluster> nos;
    private AtomicInteger contadorRoundRobin;

    public BalanceadorCarga() {
        this.nos = new ArrayList<>();
        this.contadorRoundRobin = new AtomicInteger(0);
    }

    public void adicionarNo(NoCluster no) {
        nos.add(no);
        System.out.println("Nó " + no.getId() + " adicionado ao cluster");
    }

    public void removerNo(String idNo) {
        nos.removeIf(no -> no.getId().equals(idNo));
        System.out.println("Nó " + idNo + " removido do cluster");
    }

    // Algoritmo Round Robin
    public NoCluster selecionarNoRoundRobin() {
        List<NoCluster> nosAtivos = getNosAtivos();
        if (nosAtivos.isEmpty()) return null;

        int indice = contadorRoundRobin.getAndIncrement() % nosAtivos.size();
        return nosAtivos.get(indice);
    }

    // Algoritmo de menor carga
    public NoCluster selecionarNoMenorCarga() {
        return getNosAtivos().stream()
            .min(Comparator.comparingDouble(NoCluster::getCargaAtual))
            .orElse(null);
    }

    public void exibirStatusCluster() {
        System.out.println("\n=== Status do Cluster ===");
        for (NoCluster no : nos) {
            String status = no.isAtivo() ? "ATIVO" : "INATIVO";
            double carga = no.getCargaAtual() * 100;
            System.out.printf("Nó %s: %s | Carga: %.1f%% (%d/%d requisições)\n",
                no.getId(), status, carga,
                no.getRequisicoesPendentes(), no.getCapacidadeMaxima());
        }
        System.out.println("========================\n");
    }

    // Métodos públicos para acessar os nós
    public List<NoCluster> getNos() {
        return nos;
    }

    public List<NoCluster> getNosAtivos() {
        List<NoCluster> ativos = new ArrayList<>();
        for (NoCluster no : nos) {
            if (no.isAtivo()) ativos.add(no);
        }
        return ativos;
    }

    public NoCluster getNoById(String idNo) {
        for (NoCluster no : nos) {
            if (no.getId().equals(idNo)) return no;
        }
        return null;
    }
}

// Simulador principal
public class SimuladorCluster {
    private BalanceadorCarga balanceador;
    private ExecutorService executor;

    public SimuladorCluster() {
        this.balanceador = new BalanceadorCarga();
        this.executor = Executors.newFixedThreadPool(10);
    }

    public void inicializarCluster() {
        // Cria nós do cluster com diferentes capacidades
        balanceador.adicionarNo(new NoCluster("Web-01", 5));
        balanceador.adicionarNo(new NoCluster("Web-02", 3));
        balanceador.adicionarNo(new NoCluster("Web-03", 4));
        balanceador.adicionarNo(new NoCluster("Web-04", 6));
    }

    public void simularRequisicoes(int numeroRequisicoes, String algoritmo) {
        System.out.println("Iniciando simulação com " + numeroRequisicoes +
                          " requisições usando algoritmo: " + algoritmo);

        List<CompletableFuture<String>> futuros = new ArrayList<>();

        for (int i = 1; i <= numeroRequisicoes; i++) {
            final int reqId = i;

            CompletableFuture<String> futuro = CompletableFuture.supplyAsync(() -> {
                NoCluster noSelecionado;

                if ("round-robin".equals(algoritmo)) {
                    noSelecionado = balanceador.selecionarNoRoundRobin();
                } else {
                    noSelecionado = balanceador.selecionarNoMenorCarga();
                }

                if (noSelecionado == null) {
                    return "ERRO: Nenhum nó disponível para requisição " + reqId;
                }

                try {
                    String resultado = noSelecionado.processarRequisicao("REQ-" + reqId).get();
                    return resultado;
                } catch (Exception e) {
                    return "ERRO: Falha ao processar requisição " + reqId;
                }
            }, executor);

            futuros.add(futuro);

            // Pequena pausa entre requisições
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // Aguarda todas as requisições terminarem
        CompletableFuture.allOf(futuros.toArray(new CompletableFuture[0]))
            .thenRun(() -> {
                System.out.println("\n=== Resultados das Requisições ===");
                for (int i = 0; i < futuros.size(); i++) {
                    try {
                        System.out.println((i + 1) + ". " + futuros.get(i).get());
                    } catch (Exception e) {
                        System.out.println((i + 1) + ". ERRO: " + e.getMessage());
                    }
                }
                balanceador.exibirStatusCluster();
            }).join();
    }

    public void simularFalhaNo(String idNo) {
        System.out.println("Simulando falha no nó: " + idNo);
        NoCluster no = balanceador.getNoById(idNo);
        if (no != null) {
            no.setAtivo(false);
        }
    }

    public void recuperarNo(String idNo) {
        System.out.println("Recuperando nó: " + idNo);
        NoCluster no = balanceador.getNoById(idNo);
        if (no != null) {
            no.setAtivo(true);
        }
    }

    public static void main(String[] args) {
        SimuladorCluster simulador = new SimuladorCluster();

        // Inicializa o cluster
        simulador.inicializarCluster();
        simulador.balanceador.exibirStatusCluster();

        // Simula requisições com Round Robin
        simulador.simularRequisicoes(8, "round-robin");

        // Simula falha de um nó
        simulador.simularFalhaNo("Web-02");
        simulador.balanceador.exibirStatusCluster();

        // Simula mais requisições com menor carga
        simulador.simularRequisicoes(6, "menor-carga");

        // Recupera o nó
        simulador.recuperarNo("Web-02");
        simulador.balanceador.exibirStatusCluster();

        System.out.println("Simulação concluída!");
        System.exit(0);
    }
}