import React, { createContext, useState, useEffect, useContext } from 'react';
import AsyncStorage from '@react-native-async-storage/async-storage';

const FinanceContext = createContext();

export const FinanceProvider = ({ children }) => {
  const [transactions, setTransactions] = useState([]);
  const [categories, setCategories] = useState([
    { id: '1', name: 'Alimentação', type: 'expense', icon: 'food', color: '#FF6B6B' },
    { id: '2', name: 'Transporte', type: 'expense', icon: 'car', color: '#4ECDC4' },
    { id: '3', name: 'Moradia', type: 'expense', icon: 'home', color: '#45B7D1' },
    { id: '4', name: 'Saúde', type: 'expense', icon: 'medical-bag', color: '#96CEB4' },
    { id: '5', name: 'Lazer', type: 'expense', icon: 'gamepad-variant', color: '#FFEAA7' },
    { id: '6', name: 'Educação', type: 'expense', icon: 'school', color: '#DFE6E9' },
    { id: '7', name: 'Salário', type: 'income', icon: 'cash', color: '#00B894' },
    { id: '8', name: 'Investimentos', type: 'income', icon: 'trending-up', color: '#00CEC9' },
    { id: '9', name: 'Freelance', type: 'income', icon: 'laptop', color: '#6C5CE7' },
    { id: '10', name: 'Outros', type: 'both', icon: 'dots-horizontal', color: '#B2BEC3' },
  ]);

  useEffect(() => {
    loadTransactions();
  }, []);

  const loadTransactions = async () => {
    try {
      const storedTransactions = await AsyncStorage.getItem('transactions');
      if (storedTransactions) {
        setTransactions(JSON.parse(storedTransactions));
      }
    } catch (error) {
      console.error('Erro ao carregar transações:', error);
    }
  };

  const saveTransactions = async (newTransactions) => {
    try {
      await AsyncStorage.setItem('transactions', JSON.stringify(newTransactions));
    } catch (error) {
      console.error('Erro ao salvar transações:', error);
    }
  };

  const addTransaction = (transaction) => {
    const newTransaction = {
      ...transaction,
      id: Date.now().toString(),
      date: new Date().toISOString(),
    };
    const updatedTransactions = [newTransaction, ...transactions];
    setTransactions(updatedTransactions);
    saveTransactions(updatedTransactions);
  };

  const deleteTransaction = (id) => {
    const updatedTransactions = transactions.filter(t => t.id !== id);
    setTransactions(updatedTransactions);
    saveTransactions(updatedTransactions);
  };

  const getBalance = () => {
    const income = transactions
      .filter(t => t.type === 'income')
      .reduce((sum, t) => sum + parseFloat(t.amount), 0);

    const expense = transactions
      .filter(t => t.type === 'expense')
      .reduce((sum, t) => sum + parseFloat(t.amount), 0);

    return {
      income,
      expense,
      balance: income - expense,
    };
  };

  const getTransactionsByCategory = () => {
    const categorized = {};

    transactions.forEach(transaction => {
      const categoryId = transaction.categoryId;
      if (!categorized[categoryId]) {
        categorized[categoryId] = {
          total: 0,
          count: 0,
          category: categories.find(c => c.id === categoryId),
        };
      }
      categorized[categoryId].total += parseFloat(transaction.amount);
      categorized[categoryId].count += 1;
    });

    return Object.values(categorized).sort((a, b) => b.total - a.total);
  };

  const getMonthlyData = () => {
    const monthlyData = {};

    transactions.forEach(transaction => {
      const date = new Date(transaction.date);
      const monthYear = `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}`;

      if (!monthlyData[monthYear]) {
        monthlyData[monthYear] = { income: 0, expense: 0 };
      }

      if (transaction.type === 'income') {
        monthlyData[monthYear].income += parseFloat(transaction.amount);
      } else {
        monthlyData[monthYear].expense += parseFloat(transaction.amount);
      }
    });

    return monthlyData;
  };

  return (
    <FinanceContext.Provider
      value={{
        transactions,
        categories,
        addTransaction,
        deleteTransaction,
        getBalance,
        getTransactionsByCategory,
        getMonthlyData,
      }}
    >
      {children}
    </FinanceContext.Provider>
  );
};

export const useFinance = () => {
  const context = useContext(FinanceContext);
  if (!context) {
    throw new Error('useFinance deve ser usado dentro de um FinanceProvider');
  }
  return context;
};
