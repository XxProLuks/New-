import React, { useState } from 'react';
import {
  View,
  Text,
  StyleSheet,
  FlatList,
  TouchableOpacity,
  Alert,
} from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { useFinancas } from '../context/FinancasContext';

export default function TransacoesScreen() {
  const { transacoes, removerTransacao } = useFinancas();
  const [filtro, setFiltro] = useState('todas');

  const transacoesFiltradas = transacoes.filter(t => {
    if (filtro === 'todas') return true;
    return t.tipo === filtro;
  });

  const confirmarRemocao = (id, descricao) => {
    Alert.alert(
      'Confirmar Exclusão',
      `Deseja realmente excluir "${descricao}"?`,
      [
        { text: 'Cancelar', style: 'cancel' },
        {
          text: 'Excluir',
          style: 'destructive',
          onPress: () => removerTransacao(id),
        },
      ]
    );
  };

  const formatarData = (dataISO) => {
    const data = new Date(dataISO);
    return data.toLocaleDateString('pt-BR', {
      day: '2-digit',
      month: '2-digit',
      year: 'numeric',
    });
  };

  const renderTransacao = ({ item }) => (
    <View style={styles.transacaoCard}>
      <View style={styles.transacaoIcone}>
        <Ionicons
          name={item.tipo === 'receita' ? 'arrow-up-circle' : 'arrow-down-circle'}
          size={32}
          color={item.tipo === 'receita' ? '#10b981' : '#ef4444'}
        />
      </View>
      
      <View style={styles.transacaoInfo}>
        <Text style={styles.transacaoDescricao}>{item.descricao}</Text>
        <Text style={styles.transacaoCategoria}>{item.categoria}</Text>
        <Text style={styles.transacaoData}>{formatarData(item.data)}</Text>
      </View>
      
      <View style={styles.transacaoValorContainer}>
        <Text
          style={[
            styles.transacaoValor,
            item.tipo === 'receita' ? styles.valorReceita : styles.valorDespesa,
          ]}
        >
          {item.tipo === 'receita' ? '+' : '-'} R$ {item.valor.toFixed(2).replace('.', ',')}
        </Text>
        <TouchableOpacity
          style={styles.botaoExcluir}
          onPress={() => confirmarRemocao(item.id, item.descricao)}
        >
          <Ionicons name="trash-outline" size={20} color="#ef4444" />
        </TouchableOpacity>
      </View>
    </View>
  );

  return (
    <View style={styles.container}>
      <View style={styles.filtrosContainer}>
        <TouchableOpacity
          style={[styles.filtroChip, filtro === 'todas' && styles.filtroAtivo]}
          onPress={() => setFiltro('todas')}
        >
          <Text style={[styles.filtroTexto, filtro === 'todas' && styles.filtroTextoAtivo]}>
            Todas
          </Text>
        </TouchableOpacity>
        
        <TouchableOpacity
          style={[styles.filtroChip, filtro === 'receita' && styles.filtroAtivo]}
          onPress={() => setFiltro('receita')}
        >
          <Text style={[styles.filtroTexto, filtro === 'receita' && styles.filtroTextoAtivo]}>
            Receitas
          </Text>
        </TouchableOpacity>
        
        <TouchableOpacity
          style={[styles.filtroChip, filtro === 'despesa' && styles.filtroAtivo]}
          onPress={() => setFiltro('despesa')}
        >
          <Text style={[styles.filtroTexto, filtro === 'despesa' && styles.filtroTextoAtivo]}>
            Despesas
          </Text>
        </TouchableOpacity>
      </View>

      {transacoesFiltradas.length === 0 ? (
        <View style={styles.emptyContainer}>
          <Ionicons name="wallet-outline" size={64} color="#4b5563" />
          <Text style={styles.emptyTexto}>Nenhuma transação encontrada</Text>
          <Text style={styles.emptySubtexto}>
            Adicione receitas e despesas na tela inicial
          </Text>
        </View>
      ) : (
        <FlatList
          data={transacoesFiltradas}
          renderItem={renderTransacao}
          keyExtractor={item => item.id}
          showsVerticalScrollIndicator={false}
          contentContainerStyle={styles.lista}
        />
      )}
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: '#111827',
  },
  filtrosContainer: {
    flexDirection: 'row',
    padding: 16,
    gap: 8,
  },
  filtroChip: {
    flex: 1,
    backgroundColor: '#1f2937',
    borderRadius: 20,
    paddingVertical: 10,
    paddingHorizontal: 16,
    alignItems: 'center',
    borderWidth: 1,
    borderColor: '#374151',
  },
  filtroAtivo: {
    backgroundColor: '#3b82f6',
    borderColor: '#3b82f6',
  },
  filtroTexto: {
    color: '#9ca3af',
    fontSize: 14,
    fontWeight: '600',
  },
  filtroTextoAtivo: {
    color: '#fff',
  },
  lista: {
    padding: 16,
    paddingTop: 0,
  },
  transacaoCard: {
    backgroundColor: '#1f2937',
    borderRadius: 12,
    padding: 16,
    marginBottom: 12,
    flexDirection: 'row',
    alignItems: 'center',
    borderWidth: 1,
    borderColor: '#374151',
  },
  transacaoIcone: {
    marginRight: 12,
  },
  transacaoInfo: {
    flex: 1,
  },
  transacaoDescricao: {
    color: '#fff',
    fontSize: 16,
    fontWeight: 'bold',
    marginBottom: 4,
  },
  transacaoCategoria: {
    color: '#9ca3af',
    fontSize: 12,
    marginBottom: 2,
  },
  transacaoData: {
    color: '#6b7280',
    fontSize: 12,
  },
  transacaoValorContainer: {
    alignItems: 'flex-end',
  },
  transacaoValor: {
    fontSize: 16,
    fontWeight: 'bold',
    marginBottom: 8,
  },
  valorReceita: {
    color: '#10b981',
  },
  valorDespesa: {
    color: '#ef4444',
  },
  botaoExcluir: {
    padding: 4,
  },
  emptyContainer: {
    flex: 1,
    justifyContent: 'center',
    alignItems: 'center',
    padding: 32,
  },
  emptyTexto: {
    color: '#9ca3af',
    fontSize: 18,
    fontWeight: 'bold',
    marginTop: 16,
    marginBottom: 8,
  },
  emptySubtexto: {
    color: '#6b7280',
    fontSize: 14,
    textAlign: 'center',
  },
});
