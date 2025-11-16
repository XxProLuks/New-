import React from 'react';
import { View, Text, StyleSheet, ScrollView, TouchableOpacity, Dimensions } from 'react-native';
import { Card, FAB } from 'react-native-paper';
import { MaterialCommunityIcons } from '@expo/vector-icons';
import { useFinance } from '../contexts/FinanceContext';

const { width } = Dimensions.get('window');

export default function DashboardScreen({ navigation }) {
  const { transactions, getBalance } = useFinance();
  const balance = getBalance();

  const formatCurrency = (value) => {
    return `R$ ${value.toFixed(2).replace('.', ',')}`;
  };

  const recentTransactions = transactions.slice(0, 5);

  const formatDate = (dateString) => {
    const date = new Date(dateString);
    return `${String(date.getDate()).padStart(2, '0')}/${String(date.getMonth() + 1).padStart(2, '0')}`;
  };

  return (
    <View style={styles.container}>
      <ScrollView style={styles.scrollView}>
        <View style={styles.header}>
          <Text style={styles.headerTitle}>Minhas Finanças</Text>
          <Text style={styles.headerSubtitle}>Resumo Geral</Text>
        </View>

        <View style={styles.balanceContainer}>
          <View style={[styles.balanceCard, styles.balanceMain]}>
            <Text style={styles.balanceLabel}>Saldo Total</Text>
            <Text style={styles.balanceValue}>{formatCurrency(balance.balance)}</Text>
          </View>

          <View style={styles.inlineCards}>
            <View style={[styles.miniCard, styles.incomeCard]}>
              <MaterialCommunityIcons name="arrow-up-circle" size={24} color="#00B894" />
              <Text style={styles.miniCardLabel}>Receitas</Text>
              <Text style={styles.miniCardValue}>{formatCurrency(balance.income)}</Text>
            </View>

            <View style={[styles.miniCard, styles.expenseCard]}>
              <MaterialCommunityIcons name="arrow-down-circle" size={24} color="#FF6B6B" />
              <Text style={styles.miniCardLabel}>Despesas</Text>
              <Text style={styles.miniCardValue}>{formatCurrency(balance.expense)}</Text>
            </View>
          </View>
        </View>

        <View style={styles.section}>
          <View style={styles.sectionHeader}>
            <Text style={styles.sectionTitle}>Transações Recentes</Text>
            <TouchableOpacity onPress={() => navigation.navigate('Transactions')}>
              <Text style={styles.seeAll}>Ver todas</Text>
            </TouchableOpacity>
          </View>

          {recentTransactions.length === 0 ? (
            <View style={styles.emptyState}>
              <MaterialCommunityIcons name="wallet-outline" size={64} color="#ccc" />
              <Text style={styles.emptyStateText}>Nenhuma transação registrada</Text>
              <Text style={styles.emptyStateSubtext}>Toque no botão + para adicionar</Text>
            </View>
          ) : (
            recentTransactions.map((transaction) => (
              <Card key={transaction.id} style={styles.transactionCard}>
                <View style={styles.transactionRow}>
                  <View style={[
                    styles.iconContainer,
                    { backgroundColor: transaction.type === 'income' ? '#E8F8F5' : '#FADBD8' }
                  ]}>
                    <MaterialCommunityIcons
                      name={transaction.type === 'income' ? 'arrow-up' : 'arrow-down'}
                      size={24}
                      color={transaction.type === 'income' ? '#00B894' : '#FF6B6B'}
                    />
                  </View>
                  <View style={styles.transactionInfo}>
                    <Text style={styles.transactionDescription}>{transaction.description}</Text>
                    <Text style={styles.transactionDate}>{formatDate(transaction.date)}</Text>
                  </View>
                  <Text style={[
                    styles.transactionAmount,
                    { color: transaction.type === 'income' ? '#00B894' : '#FF6B6B' }
                  ]}>
                    {transaction.type === 'income' ? '+' : '-'}{formatCurrency(parseFloat(transaction.amount))}
                  </Text>
                </View>
              </Card>
            ))
          )}
        </View>
      </ScrollView>

      <FAB
        style={styles.fab}
        icon="plus"
        onPress={() => navigation.navigate('AddTransaction')}
        color="white"
      />
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: '#F5F6FA',
  },
  scrollView: {
    flex: 1,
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
  balanceContainer: {
    padding: 20,
    marginTop: -20,
  },
  balanceCard: {
    backgroundColor: 'white',
    borderRadius: 15,
    padding: 20,
    shadowColor: '#000',
    shadowOffset: { width: 0, height: 2 },
    shadowOpacity: 0.1,
    shadowRadius: 8,
    elevation: 5,
    marginBottom: 15,
  },
  balanceMain: {
    alignItems: 'center',
  },
  balanceLabel: {
    fontSize: 16,
    color: '#666',
    marginBottom: 8,
  },
  balanceValue: {
    fontSize: 36,
    fontWeight: 'bold',
    color: '#2D3436',
  },
  inlineCards: {
    flexDirection: 'row',
    justifyContent: 'space-between',
  },
  miniCard: {
    backgroundColor: 'white',
    borderRadius: 15,
    padding: 15,
    flex: 1,
    marginHorizontal: 5,
    shadowColor: '#000',
    shadowOffset: { width: 0, height: 2 },
    shadowOpacity: 0.1,
    shadowRadius: 8,
    elevation: 5,
  },
  miniCardLabel: {
    fontSize: 12,
    color: '#666',
    marginTop: 8,
    marginBottom: 4,
  },
  miniCardValue: {
    fontSize: 18,
    fontWeight: 'bold',
    color: '#2D3436',
  },
  section: {
    padding: 20,
    paddingTop: 0,
  },
  sectionHeader: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    marginBottom: 15,
  },
  sectionTitle: {
    fontSize: 20,
    fontWeight: 'bold',
    color: '#2D3436',
  },
  seeAll: {
    color: '#6C5CE7',
    fontSize: 14,
    fontWeight: '600',
  },
  transactionCard: {
    marginBottom: 10,
    borderRadius: 12,
    backgroundColor: 'white',
  },
  transactionRow: {
    flexDirection: 'row',
    alignItems: 'center',
    padding: 15,
  },
  iconContainer: {
    width: 45,
    height: 45,
    borderRadius: 12,
    alignItems: 'center',
    justifyContent: 'center',
    marginRight: 12,
  },
  transactionInfo: {
    flex: 1,
  },
  transactionDescription: {
    fontSize: 16,
    fontWeight: '600',
    color: '#2D3436',
    marginBottom: 2,
  },
  transactionDate: {
    fontSize: 12,
    color: '#999',
  },
  transactionAmount: {
    fontSize: 18,
    fontWeight: 'bold',
  },
  emptyState: {
    alignItems: 'center',
    padding: 40,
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
  },
  fab: {
    position: 'absolute',
    margin: 16,
    right: 0,
    bottom: 0,
    backgroundColor: '#6C5CE7',
  },
});
