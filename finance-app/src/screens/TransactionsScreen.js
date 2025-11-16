import React, { useState } from 'react';
import { View, Text, StyleSheet, ScrollView, TouchableOpacity, Alert } from 'react-native';
import { Card, Searchbar, Chip, FAB } from 'react-native-paper';
import { MaterialCommunityIcons } from '@expo/vector-icons';
import { useFinance } from '../contexts/FinanceContext';

export default function TransactionsScreen({ navigation }) {
  const { transactions, deleteTransaction, categories } = useFinance();
  const [searchQuery, setSearchQuery] = useState('');
  const [filterType, setFilterType] = useState('all'); // all, income, expense

  const formatCurrency = (value) => {
    return `R$ ${value.toFixed(2).replace('.', ',')}`;
  };

  const formatDate = (dateString) => {
    const date = new Date(dateString);
    return `${String(date.getDate()).padStart(2, '0')}/${String(date.getMonth() + 1).padStart(2, '0')}/${date.getFullYear()}`;
  };

  const filteredTransactions = transactions.filter(transaction => {
    const matchesSearch = transaction.description.toLowerCase().includes(searchQuery.toLowerCase());
    const matchesFilter = filterType === 'all' || transaction.type === filterType;
    return matchesSearch && matchesFilter;
  });

  const handleDelete = (id, description) => {
    Alert.alert(
      'Confirmar Exclusão',
      `Deseja realmente excluir a transação "${description}"?`,
      [
        { text: 'Cancelar', style: 'cancel' },
        {
          text: 'Excluir',
          onPress: () => deleteTransaction(id),
          style: 'destructive'
        }
      ]
    );
  };

  const getCategoryInfo = (categoryId) => {
    return categories.find(c => c.id === categoryId) || { name: 'Outros', icon: 'help', color: '#999' };
  };

  return (
    <View style={styles.container}>
      <View style={styles.header}>
        <Text style={styles.headerTitle}>Transações</Text>
        <Text style={styles.headerSubtitle}>{filteredTransactions.length} registros</Text>
      </View>

      <View style={styles.filterContainer}>
        <Searchbar
          placeholder="Buscar transações..."
          onChangeText={setSearchQuery}
          value={searchQuery}
          style={styles.searchBar}
        />

        <View style={styles.chipContainer}>
          <Chip
            selected={filterType === 'all'}
            onPress={() => setFilterType('all')}
            style={[styles.chip, filterType === 'all' && styles.chipSelected]}
            textStyle={filterType === 'all' ? styles.chipTextSelected : styles.chipText}
          >
            Todas
          </Chip>
          <Chip
            selected={filterType === 'income'}
            onPress={() => setFilterType('income')}
            style={[styles.chip, filterType === 'income' && styles.chipSelectedIncome]}
            textStyle={filterType === 'income' ? styles.chipTextSelected : styles.chipText}
            icon="arrow-up"
          >
            Receitas
          </Chip>
          <Chip
            selected={filterType === 'expense'}
            onPress={() => setFilterType('expense')}
            style={[styles.chip, filterType === 'expense' && styles.chipSelectedExpense]}
            textStyle={filterType === 'expense' ? styles.chipTextSelected : styles.chipText}
            icon="arrow-down"
          >
            Despesas
          </Chip>
        </View>
      </View>

      <ScrollView style={styles.scrollView}>
        {filteredTransactions.length === 0 ? (
          <View style={styles.emptyState}>
            <MaterialCommunityIcons name="file-search-outline" size={64} color="#ccc" />
            <Text style={styles.emptyStateText}>
              {searchQuery ? 'Nenhuma transação encontrada' : 'Nenhuma transação registrada'}
            </Text>
          </View>
        ) : (
          filteredTransactions.map((transaction) => {
            const category = getCategoryInfo(transaction.categoryId);
            return (
              <Card key={transaction.id} style={styles.transactionCard}>
                <TouchableOpacity
                  onLongPress={() => handleDelete(transaction.id, transaction.description)}
                >
                  <View style={styles.transactionRow}>
                    <View style={[
                      styles.iconContainer,
                      { backgroundColor: category.color + '20' }
                    ]}>
                      <MaterialCommunityIcons
                        name={category.icon}
                        size={24}
                        color={category.color}
                      />
                    </View>
                    <View style={styles.transactionInfo}>
                      <Text style={styles.transactionDescription}>{transaction.description}</Text>
                      <View style={styles.transactionMeta}>
                        <Text style={styles.transactionCategory}>{category.name}</Text>
                        <Text style={styles.transactionDate}> • {formatDate(transaction.date)}</Text>
                      </View>
                      {transaction.notes && (
                        <Text style={styles.transactionNotes}>{transaction.notes}</Text>
                      )}
                    </View>
                    <View style={styles.amountContainer}>
                      <Text style={[
                        styles.transactionAmount,
                        { color: transaction.type === 'income' ? '#00B894' : '#FF6B6B' }
                      ]}>
                        {transaction.type === 'income' ? '+' : '-'}{formatCurrency(parseFloat(transaction.amount))}
                      </Text>
                      <MaterialCommunityIcons
                        name={transaction.type === 'income' ? 'arrow-up-circle' : 'arrow-down-circle'}
                        size={20}
                        color={transaction.type === 'income' ? '#00B894' : '#FF6B6B'}
                      />
                    </View>
                  </View>
                </TouchableOpacity>
              </Card>
            );
          })
        )}
        <View style={{ height: 80 }} />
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
  header: {
    backgroundColor: '#6C5CE7',
    padding: 20,
    paddingTop: 50,
    paddingBottom: 20,
  },
  headerTitle: {
    fontSize: 28,
    fontWeight: 'bold',
    color: 'white',
    marginBottom: 5,
  },
  headerSubtitle: {
    fontSize: 14,
    color: 'rgba(255,255,255,0.8)',
  },
  filterContainer: {
    backgroundColor: 'white',
    padding: 15,
    borderBottomWidth: 1,
    borderBottomColor: '#f0f0f0',
  },
  searchBar: {
    elevation: 0,
    backgroundColor: '#F5F6FA',
  },
  chipContainer: {
    flexDirection: 'row',
    marginTop: 10,
    gap: 8,
  },
  chip: {
    backgroundColor: '#F5F6FA',
  },
  chipSelected: {
    backgroundColor: '#6C5CE7',
  },
  chipSelectedIncome: {
    backgroundColor: '#00B894',
  },
  chipSelectedExpense: {
    backgroundColor: '#FF6B6B',
  },
  chipText: {
    color: '#666',
  },
  chipTextSelected: {
    color: 'white',
  },
  scrollView: {
    flex: 1,
    padding: 15,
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
    width: 50,
    height: 50,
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
    marginBottom: 4,
  },
  transactionMeta: {
    flexDirection: 'row',
    alignItems: 'center',
  },
  transactionCategory: {
    fontSize: 12,
    color: '#666',
  },
  transactionDate: {
    fontSize: 12,
    color: '#999',
  },
  transactionNotes: {
    fontSize: 12,
    color: '#999',
    marginTop: 4,
    fontStyle: 'italic',
  },
  amountContainer: {
    alignItems: 'flex-end',
  },
  transactionAmount: {
    fontSize: 18,
    fontWeight: 'bold',
    marginBottom: 4,
  },
  emptyState: {
    alignItems: 'center',
    padding: 60,
    marginTop: 40,
  },
  emptyStateText: {
    fontSize: 16,
    color: '#666',
    marginTop: 15,
    textAlign: 'center',
  },
  fab: {
    position: 'absolute',
    margin: 16,
    right: 0,
    bottom: 0,
    backgroundColor: '#6C5CE7',
  },
});
