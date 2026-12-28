# Medição de desempenho

Execute na raiz do projeto com Python 3.10+ e Cargo. Cada execução cria uma pasta nova. Use a mesma máquina, versão do Rust, carga de trabalho e número de repetições nas duas revisões. Evite compilações concorrentes.

```bash
python3 tools/performance/bench.py run target/performance/base --repeat 4
# Depois da alteração
python3 tools/performance/bench.py run target/performance/new --repeat 4
python3 tools/performance/bench.py compare target/performance/base target/performance/new
python3 tools/performance/bench.py summary target/performance/base
```

Use `--suite runtime` no comando `run` para escolher um alvo. É possível repetir essa opção. Cada pasta contém os CSVs brutos e um registro do commit, arquivos modificados, compilador e sistema. Redirecione a saída padrão para guardar o resumo. A comparação exige os mesmos cenários e métricas e informa a variação percentual da mediana em relação à primeira execução. Valores positivos indicam aumento. Uma base zero deixa a porcentagem vazia. A coluna `mad` indica o desvio absoluto mediano. Poucas repetições servem para exploração.

- `graph_construction` compara o planejamento exaustivo e o atual. O caso de 10.000 tarefas pode levar vários segundos por repetição.
- `dense_graph` compara grafos completos com a construção direta. Use seis repetições para equilibrar a ordem dos grupos de dois e três métodos.
- `graph_planning` mede etapas isoladas. A formatação inclui outra ordenação. Evite somar as colunas. Os tempos passaram de microssegundos para nanossegundos.
- `runtime` executa comandos reais apenas no método `scheduler`. O tempo inclui o lançamento dos processos. O método `audit` monta o JSON das arestas sem gravar em disco. O método `serialization` inclui a conversão do grafo e a codificação JSON.

O pico de memória em KiB inclui a preparação do processo e do grafo. Campos de memória ficam vazios quando o sistema não fornece os dados em /proc. Cada amostra roda em um processo novo. Os exemplos em `examples/` continuam disponíveis para comparações externas e demonstrações.

## Perfis com GNU gprofng

```bash
mkdir -p target/performance
python3 tools/performance/profile.py cpu graph_planning pairs 10000 production target/performance/cpu.er --iterations 10
python3 tools/performance/profile.py heap runtime pairs 1000 audit target/performance/heap.er
```

Use um diretório novo terminado em `.er`. Os argumentos identificam modo, alvo, cenário, número de tarefas, método e saída. O coletor acompanha o processo inteiro, com as repetições indicadas por `--iterations` (uma por padrão), incluindo preparação e validação. Processos filhos ficam fora do perfil. A instrumentação altera o tempo e o consumo de memória. Use os CSVs sem instrumentação para as comparações.
