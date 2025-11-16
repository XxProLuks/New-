import React from 'react';
import { View, Text, StyleSheet, ScrollView, Dimensions } from 'react-native';
import { Card } from 'react-native-paper';
import { MaterialCommunityIcons } from '@expo/vector-icons';
import { useFinance } from '../contexts/FinanceContext';

const { width } = Dimensions.get('window');

export default function ReportsScreen() {
  const { getBalance, getTransactionsByCategory, getMonthlyData, transactions } = useFinance();
  const balance = getBalance();
  const categoryData = getTransactionsByCategory();
  const monthlyData = getMonthlyData();

  const formatCurrency = (value) => {
    return `R$ ${value.toFixed(2).replace('.', ',')}`;
  };

  const getPercentage = (value, total) => {
    if (total === 0) return 0;
    return ((value / total) * 100).toFixed(1);
  };

  const expensesByCategory = categoryData.filter(item =>
    item.category && item.category.type === 'expense'
  );

  const incomeByCategory = categoryData.filter(item =>
    item.category && item.category.type === 'income'
  );

  const monthlyEntries = Object.entries(monthlyData).sort((a, b) => b[0].localeCompare(a[0])).slice(0, 6);

  return (
    <ScrollView style={styles.container}>
      <View style={styles.header}>
        <Text style={styles.headerTitle}>Relatórios</Text>
        <Text style={styles.headerSubtitle}>Análise Financeira</Text>
      </View>

      {/* Resumo Geral */}
      <View style={styles.section}>
        <Text style={styles.sectionTitle}>Resumo Geral</Text>
        <Card style={styles.summaryCard}>
          <View style={styles.summaryRow}>
            <View style={styles.summaryItem}>
              <MaterialCommunityIcons name="wallet" size={32} color="#6C5CE7" />
              <Text style={styles.summaryLabel}>Saldo Atual</Text>
              <Text style={[styles.summaryValue, { color: balance.balance >= 0 ? '#00B894' : '#FF6B6B' }]}>
                {formatCurrency(balance.balance)}
              </Text>
            </View>
            <View style={styles.summaryItem}>
              <MaterialCommunityIcons name="chart-line" size={32} color="#00B894" />
              <Text style={styles.summaryLabel}>Total Receitas</Text>
              <Text style={[styles.summaryValue, { color: '#00B894' }]}>
                {formatCurrency(balance.income)}
              </Text>
            </View>
            <View style={styles.summaryItem}>
              <MaterialCommunityIcons name="chart-line-variant" size={32} color="#FF6B6B" />
              <Text style={styles.summaryLabel}>Total Despesas</Text>
              <Text style={[styles.summaryValue, { color: '#FF6B6B' }]}>
                {formatCurrency(balance.expense)}
              </Text>
            </View>
          </View>
        </Card>
      </View>

      {/* Despesas por Categoria */}
      {expensesByCategory.length > 0 && (
        <View style={styles.section}>
          <Text style={styles.sectionTitle}>Despesas por Categoria</Text>
          <Card style={styles.card}>
            {expensesByCategory.map((item, index) => (
              <View key={index} style={styles.categoryItem}>
                <View style={styles.categoryHeader}>
                  <View style={styles.categoryLeft}>
                    <View style={[styles.categoryIcon, { backgroundColor: item.category.color + '20' }]}>
                      <MaterialCommunityIcons
                        name={item.category.icon}
                        size={24}
                        color={item.category.color}
                      />
                    </View>
                    <View>
                      <Text style={styles.categoryName}>{item.category.name}</Text>
                      <Text style={styles.categoryCount}>{item.count} transações</Text>
                    </View>
                  </View>
                  <View style={styles.categoryRight}>
                    <Text style={styles.categoryValue}>{formatCurrency(item.total)}</Text>
                    <Text style={styles.categoryPercentage}>
                      {getPercentage(item.total, balance.expense)}%
                    </Text>
                  </View>
                </View>
                <View style={styles.progressBar}>
                  <View
                    style={[
                      styles.progressFill,
                      {
                        width: `${getPercentage(item.total, balance.expense)}%`,
                        backgroundColor: item.category.color
                      }
                    ]}
                  />
                </View>
              </View>
            ))}
          </Card>
        </View>
      )}

      {/* Receitas por Categoria */}
      {incomeByCategory.length > 0 && (
        <View style={styles.section}>
          <Text style={styles.sectionTitle}>Receitas por Categoria</Text>
          <Card style={styles.card}>
            {incomeByCategory.map((item, index) => (
              <View key={index} style={styles.categoryItem}>
                <View style={styles.categoryHeader}>
                  <View style={styles.categoryLeft}>
                    <View style={[styles.categoryIcon, { backgroundColor: item.category.color + '20' }]}>
                      <MaterialCommunityIcons
                        name={item.category.icon}
                        size={24}
                        color={item.category.color}
                      />
                    </View>
                    <View>
                      <Text style={styles.categoryName}>{item.category.name}</Text>
                      <Text style={styles.categoryCount}>{item.count} transações</Text>
                    </View>
                  </View>
                  <View style={styles.categoryRight}>
                    <Text style={styles.categoryValue}>{formatCurrency(item.total)}</Text>
                    <Text style={styles.categoryPercentage}>
                      {getPercentage(item.total, balance.income)}%
                    </Text>
                  </View>
                </View>
                <View style={styles.progressBar}>
                  <View
                    style={[
                      styles.progressFill,
                      {
                        width: `${getPercentage(item.total, balance.income)}%`,
                        backgroundColor: item.category.color
                      }
                    ]}
                  />
                </View>
              </View>
            ))}
          </Card>
        </View>
      )}

      {/* Histórico Mensal */}
      {monthlyEntries.length > 0 && (
        <View style={styles.section}>
          <Text style={styles.sectionTitle}>Histórico Mensal</Text>
          <Card style={styles.card}>
            {monthlyEntries.map(([month, data]) => {
              const [year, monthNum] = month.split('-');
              const monthNames = ['Jan', 'Fev', 'Mar', 'Abr', 'Mai', 'Jun', 'Jul', 'Ago', 'Set', 'Out', 'Nov', 'Dez'];
              const monthName = monthNames[parseInt(monthNum) - 1];
              const balance = data.income - data.expense;

              return (
                <View key={month} style={styles.monthItem}>
                  <View style={styles.monthHeader}>
                    <Text style={styles.monthName}>{monthName} {year}</Text>
                    <Text style={[
                      styles.monthBalance,
                      { color: balance >= 0 ? '#00B894' : '#FF6B6B' }
                    ]}>
                      {formatCurrency(balance)}
                    </Text>
                  </View>
                  <View style={styles.monthDetails}>
                    <View style={styles.monthDetail}>
                      <MaterialCommunityIcons name="arrow-up" size={16} color="#00B894" />
                      <Text style={styles.monthDetailText}>{formatCurrency(data.income)}</Text>
                    </View>
                    <View style={styles.monthDetail}>
                      <MaterialCommunityIcons name="arrow-down" size={16} color="#FF6B6B" />
                      <Text style={styles.monthDetailText}>{formatCurrency(data.expense)}</Text>
                    </View>
                  </View>
                </View>
              );
            })}
          </Card>
        </View>
      )}

      {transactions.length === 0 && (
        <View style={styles.emptyState}>
          <MaterialCommunityIcons name="chart-box-outline" size={64} color="#ccc" />
          <Text style={styles.emptyStateText}>Nenhum dado para exibir</Text>
          <Text style={styles.emptyStateSubtext}>
            Adicione transações para ver seus relatórios
          </Text>
        </View>
      )}

      <View style={{ height: 20 }} />
    </ScrollView>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: '#F5F6FA',
  },
  header: {
    backgroundColor: '#6C5CE7',
    padding: 20,
    paddingTop: 50,
    paddingBottom: 30,
  },
  headerTitle: {
    fontSize: 28,
    fontWeight: 'bold',
    color: 'white',
    marginBottom: 5,
  },
  headerSubtitle: {
    fontSize: 16,
    color: 'rgba(255,255,255,0.8)',
  },
  section: {
    padding: 20,
  },
  sectionTitle: {
    fontSize: 20,
    fontWeight: 'bold',
    color: '#2D3436',
    marginBottom: 15,
  },
  summaryCard: {
    borderRadius: 15,
    backgroundColor: 'white',
    padding: 20,
  },
  summaryRow: {
    flexDirection: 'row',
    justifyContent: 'space-around',
  },
  summaryItem: {
    alignItems: 'center',
  },
  summaryLabel: {
    fontSize: 12,
    color: '#666',
    marginTop: 8,
    marginBottom: 4,
    textAlign: 'center',
  },
  summaryValue: {
    fontSize: 16,
    fontWeight: 'bold',
  },
  card: {
    borderRadius: 15,
    backgroundColor: 'white',
    padding: 15,
  },
  categoryItem: {
    marginBottom: 20,
  },
  categoryHeader: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    marginBottom: 10,
  },
  categoryLeft: {
    flexDirection: 'row',
    alignItems: 'center',
    flex: 1,
  },
  categoryIcon: {
    width: 45,
    height: 45,
    borderRadius: 12,
    alignItems: 'center',
    justifyContent: 'center',
    marginRight: 12,
  },
  categoryName: {
    fontSize: 16,
    fontWeight: '600',
    color: '#2D3436',
  },
  categoryCount: {
    fontSize: 12,
    color: '#999',
    marginTop: 2,
  },
  categoryRight: {
    alignItems: 'flex-end',
  },
  categoryValue: {
    fontSize: 18,
    fontWeight: 'bold',
    color: '#2D3436',
  },
  categoryPercentage: {
    fontSize: 12,
    color: '#666',
    marginTop: 2,
  },
  progressBar: {
    height: 8,
    backgroundColor: '#F0F0F0',
    borderRadius: 4,
    overflow: 'hidden',
  },
  progressFill: {
    height: '100%',
    borderRadius: 4,
  },
  monthItem: {
    borderBottomWidth: 1,
    borderBottomColor: '#F0F0F0',
    paddingVertical: 15,
  },
  monthHeader: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    marginBottom: 8,
  },
  monthName: {
    fontSize: 16,
    fontWeight: '600',
    color: '#2D3436',
  },
  monthBalance: {
    fontSize: 18,
    fontWeight: 'bold',
  },
  monthDetails: {
    flexDirection: 'row',
    gap: 20,
  },
  monthDetail: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 5,
  },
  monthDetailText: {
    fontSize: 14,
    color: '#666',
  },
  emptyState: {
    alignItems: 'center',
    padding: 60,
    marginTop: 40,
  },
  emptyStateText: {
    fontSize: 18,
    fontWeight: '600',
    color: '#666',
    marginTop: 15,
  },
  emptyStateSubtext: {
    fontSize: 14,
    color: '#999',
    marginTop: 5,
    textAlign: 'center',
  },
});
