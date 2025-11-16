import React from 'react';
import { View, Text, StyleSheet, ScrollView, Dimensions } from 'react-native';
import { LineChart, BarChart, PieChart } from 'react-native-chart-kit';
import { useFinancas } from '../context/FinancasContext';

const screenWidth = Dimensions.get('window').width;

export default function RelatoriosScreen() {
  const { obterDadosGrafico, obterTransacoesPorCategoria, obterReceitasMes, obterDespesasMes } = useFinancas();

  const dadosGrafico = obterDadosGrafico();
  const categorias = obterTransacoesPorCategoria();
  const receitasMes = obterReceitasMes();
  const despesasMes = obterDespesasMes();
  const saldoMes = receitasMes - despesasMes;

  const chartConfig = {
    backgroundColor: '#1f2937',
    backgroundGradientFrom: '#1f2937',
    backgroundGradientTo: '#1f2937',
    decimalPlaces: 0,
    color: (opacity = 1) => `rgba(59, 130, 246, ${opacity})`,
    labelColor: (opacity = 1) => `rgba(156, 163, 175, ${opacity})`,
    style: {
      borderRadius: 16,
    },
    propsForDots: {
      r: '6',
      strokeWidth: '2',
      stroke: '#3b82f6',
    },
  };

  const dadosLinha = {
    labels: dadosGrafico.map(d => d.mes),
    datasets: [
      {
        data: dadosGrafico.map(d => d.receitas),
        color: (opacity = 1) => `rgba(16, 185, 129, ${opacity})`,
        strokeWidth: 3,
      },
      {
        data: dadosGrafico.map(d => d.despesas),
        color: (opacity = 1) => `rgba(239, 68, 68, ${opacity})`,
        strokeWidth: 3,
      },
    ],
    legend: ['Receitas', 'Despesas'],
  };

  const dadosBarra = {
    labels: dadosGrafico.slice(-3).map(d => d.mes),
    datasets: [
      {
        data: dadosGrafico.slice(-3).map(d => d.receitas - d.despesas),
      },
    ],
  };

  const coresPizza = ['#3b82f6', '#10b981', '#f59e0b', '#ef4444', '#8b5cf6', '#ec4899', '#06b6d4'];
  
  const dadosPizza = Object.entries(categorias)
    .filter(([_, dados]) => dados.tipo === 'despesa')
    .map(([nome, dados], index) => ({
      name: nome,
      population: dados.total,
      color: coresPizza[index % coresPizza.length],
      legendFontColor: '#9ca3af',
      legendFontSize: 12,
    }));

  const temDados = dadosGrafico.some(d => d.receitas > 0 || d.despesas > 0);

  return (
    <ScrollView style={styles.container} showsVerticalScrollIndicator={false}>
      <View style={styles.resumoMesContainer}>
        <Text style={styles.sectionTitle}>Resumo do Mês</Text>
        <View style={styles.resumoCards}>
          <View style={[styles.miniCard, styles.receitaCard]}>
            <Text style={styles.miniCardLabel}>Receitas</Text>
            <Text style={styles.miniCardValor}>R$ {receitasMes.toFixed(2).replace('.', ',')}</Text>
          </View>
          <View style={[styles.miniCard, styles.despesaCard]}>
            <Text style={styles.miniCardLabel}>Despesas</Text>
            <Text style={styles.miniCardValor}>R$ {despesasMes.toFixed(2).replace('.', ',')}</Text>
          </View>
          <View style={[styles.miniCard, saldoMes >= 0 ? styles.saldoPositivo : styles.saldoNegativo]}>
            <Text style={styles.miniCardLabel}>Saldo</Text>
            <Text style={styles.miniCardValor}>R$ {saldoMes.toFixed(2).replace('.', ',')}</Text>
          </View>
        </View>
      </View>

      {temDados ? (
        <>
          <View style={styles.chartContainer}>
            <Text style={styles.chartTitle}>Evolução (6 meses)</Text>
            <LineChart
              data={dadosLinha}
              width={screenWidth - 40}
              height={220}
              chartConfig={chartConfig}
              bezier
              style={styles.chart}
              withInnerLines={false}
              withOuterLines={true}
              withVerticalLabels={true}
              withHorizontalLabels={true}
              fromZero={true}
            />
          </View>

          <View style={styles.chartContainer}>
            <Text style={styles.chartTitle}>Saldo Mensal (3 meses)</Text>
            <BarChart
              data={dadosBarra}
              width={screenWidth - 40}
              height={220}
              chartConfig={{
                ...chartConfig,
                color: (opacity = 1) => `rgba(16, 185, 129, ${opacity})`,
              }}
              style={styles.chart}
              showValuesOnTopOfBars={true}
              fromZero={true}
            />
          </View>

          {dadosPizza.length > 0 && (
            <View style={styles.chartContainer}>
              <Text style={styles.chartTitle}>Despesas por Categoria</Text>
              <PieChart
                data={dadosPizza}
                width={screenWidth - 40}
                height={220}
                chartConfig={chartConfig}
                accessor="population"
                backgroundColor="transparent"
                paddingLeft="15"
                absolute
                style={styles.chart}
              />
            </View>
          )}

          <View style={styles.categoriasContainer}>
            <Text style={styles.sectionTitle}>Detalhes por Categoria</Text>
            {Object.entries(categorias).map(([nome, dados]) => (
              <View key={nome} style={styles.categoriaCard}>
                <View style={styles.categoriaHeader}>
                  <Text style={styles.categoriaNome}>{nome}</Text>
                  <Text
                    style={[
                      styles.categoriaValor,
                      dados.tipo === 'receita' ? styles.valorReceita : styles.valorDespesa,
                    ]}
                  >
                    R$ {dados.total.toFixed(2).replace('.', ',')}
                  </Text>
                </View>
                <Text style={styles.categoriaInfo}>
                  {dados.quantidade} transaç{dados.quantidade === 1 ? 'ão' : 'ões'}
                </Text>
              </View>
            ))}
          </View>
        </>
      ) : (
        <View style={styles.emptyContainer}>
          <Text style={styles.emptyTexto}>📊</Text>
          <Text style={styles.emptySubtexto}>
            Adicione transações para visualizar relatórios e gráficos
          </Text>
        </View>
      )}
    </ScrollView>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: '#111827',
    padding: 20,
  },
  resumoMesContainer: {
    marginBottom: 24,
  },
  sectionTitle: {
    color: '#fff',
    fontSize: 20,
    fontWeight: 'bold',
    marginBottom: 16,
  },
  resumoCards: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    gap: 8,
  },
  miniCard: {
    flex: 1,
    backgroundColor: '#1f2937',
    borderRadius: 12,
    padding: 12,
    borderWidth: 1,
    borderColor: '#374151',
  },
  receitaCard: {
    borderLeftWidth: 4,
    borderLeftColor: '#10b981',
  },
  despesaCard: {
    borderLeftWidth: 4,
    borderLeftColor: '#ef4444',
  },
  saldoPositivo: {
    borderLeftWidth: 4,
    borderLeftColor: '#3b82f6',
  },
  saldoNegativo: {
    borderLeftWidth: 4,
    borderLeftColor: '#f59e0b',
  },
  miniCardLabel: {
    color: '#9ca3af',
    fontSize: 11,
    marginBottom: 4,
  },
  miniCardValor: {
    color: '#fff',
    fontSize: 14,
    fontWeight: 'bold',
  },
  chartContainer: {
    backgroundColor: '#1f2937',
    borderRadius: 16,
    padding: 16,
    marginBottom: 20,
    borderWidth: 1,
    borderColor: '#374151',
  },
  chartTitle: {
    color: '#fff',
    fontSize: 16,
    fontWeight: 'bold',
    marginBottom: 12,
  },
  chart: {
    borderRadius: 12,
  },
  categoriasContainer: {
    marginBottom: 20,
  },
  categoriaCard: {
    backgroundColor: '#1f2937',
    borderRadius: 12,
    padding: 16,
    marginBottom: 12,
    borderWidth: 1,
    borderColor: '#374151',
  },
  categoriaHeader: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    marginBottom: 8,
  },
  categoriaNome: {
    color: '#fff',
    fontSize: 16,
    fontWeight: 'bold',
  },
  categoriaValor: {
    fontSize: 16,
    fontWeight: 'bold',
  },
  valorReceita: {
    color: '#10b981',
  },
  valorDespesa: {
    color: '#ef4444',
  },
  categoriaInfo: {
    color: '#9ca3af',
    fontSize: 12,
  },
  emptyContainer: {
    flex: 1,
    justifyContent: 'center',
    alignItems: 'center',
    padding: 32,
    marginTop: 60,
  },
  emptyTexto: {
    fontSize: 64,
    marginBottom: 16,
  },
  emptySubtexto: {
    color: '#9ca3af',
    fontSize: 16,
    textAlign: 'center',
  },
});
