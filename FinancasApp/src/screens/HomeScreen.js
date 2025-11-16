import React, { useState } from 'react';
import {
  View,
  Text,
  StyleSheet,
  TouchableOpacity,
  Modal,
  TextInput,
  ScrollView,
  Alert,
} from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { useFinancas } from '../context/FinancasContext';

const CATEGORIAS_RECEITA = ['Salário', 'Freelance', 'Investimentos', 'Outros'];
const CATEGORIAS_DESPESA = ['Alimentação', 'Transporte', 'Moradia', 'Lazer', 'Saúde', 'Educação', 'Outros'];

export default function HomeScreen() {
  const { saldo, obterReceitasMes, obterDespesasMes, adicionarTransacao } = useFinancas();
  const [modalVisible, setModalVisible] = useState(false);
  const [tipoTransacao, setTipoTransacao] = useState('despesa');
  const [descricao, setDescricao] = useState('');
  const [valor, setValor] = useState('');
  const [categoria, setCategoria] = useState('');

  const receitasMes = obterReceitasMes();
  const despesasMes = obterDespesasMes();

  const abrirModal = (tipo) => {
    setTipoTransacao(tipo);
    setDescricao('');
    setValor('');
    setCategoria('');
    setModalVisible(true);
  };

  const salvarTransacao = () => {
    if (!descricao || !valor || !categoria) {
      Alert.alert('Erro', 'Preencha todos os campos');
      return;
    }

    const valorNumerico = parseFloat(valor.replace(',', '.'));
    if (isNaN(valorNumerico) || valorNumerico <= 0) {
      Alert.alert('Erro', 'Valor inválido');
      return;
    }

    adicionarTransacao({
      tipo: tipoTransacao,
      descricao,
      valor: valorNumerico,
      categoria,
    });

    setModalVisible(false);
    Alert.alert('Sucesso', 'Transação adicionada com sucesso!');
  };

  const categorias = tipoTransacao === 'receita' ? CATEGORIAS_RECEITA : CATEGORIAS_DESPESA;

  return (
    <View style={styles.container}>
      <ScrollView showsVerticalScrollIndicator={false}>
        <View style={styles.saldoCard}>
          <Text style={styles.saldoLabel}>Saldo Total</Text>
          <Text style={[styles.saldoValor, saldo < 0 && styles.saldoNegativo]}>
            R$ {saldo.toFixed(2).replace('.', ',')}
          </Text>
        </View>

        <View style={styles.resumoContainer}>
          <View style={[styles.resumoCard, styles.receitaCard]}>
            <Ionicons name="arrow-up-circle" size={32} color="#10b981" />
            <Text style={styles.resumoLabel}>Receitas</Text>
            <Text style={styles.resumoValor}>R$ {receitasMes.toFixed(2).replace('.', ',')}</Text>
          </View>

          <View style={[styles.resumoCard, styles.despesaCard]}>
            <Ionicons name="arrow-down-circle" size={32} color="#ef4444" />
            <Text style={styles.resumoLabel}>Despesas</Text>
            <Text style={styles.resumoValor}>R$ {despesasMes.toFixed(2).replace('.', ',')}</Text>
          </View>
        </View>

        <View style={styles.acoesContainer}>
          <TouchableOpacity
            style={[styles.botaoAcao, styles.botaoReceita]}
            onPress={() => abrirModal('receita')}
          >
            <Ionicons name="add-circle" size={24} color="#fff" />
            <Text style={styles.botaoTexto}>Nova Receita</Text>
          </TouchableOpacity>

          <TouchableOpacity
            style={[styles.botaoAcao, styles.botaoDespesa]}
            onPress={() => abrirModal('despesa')}
          >
            <Ionicons name="remove-circle" size={24} color="#fff" />
            <Text style={styles.botaoTexto}>Nova Despesa</Text>
          </TouchableOpacity>
        </View>

        <View style={styles.dicasContainer}>
          <Text style={styles.dicasTitle}>💡 Dicas Financeiras</Text>
          <Text style={styles.dicasTexto}>
            • Mantenha suas despesas abaixo de 70% da sua receita{'\n'}
            • Reserve pelo menos 20% para investimentos{'\n'}
            • Tenha uma reserva de emergência de 6 meses{'\n'}
            • Acompanhe seus gastos diariamente
          </Text>
        </View>
      </ScrollView>

      <Modal
        animationType="slide"
        transparent={true}
        visible={modalVisible}
        onRequestClose={() => setModalVisible(false)}
      >
        <View style={styles.modalOverlay}>
          <View style={styles.modalContent}>
            <View style={styles.modalHeader}>
              <Text style={styles.modalTitle}>
                {tipoTransacao === 'receita' ? 'Nova Receita' : 'Nova Despesa'}
              </Text>
              <TouchableOpacity onPress={() => setModalVisible(false)}>
                <Ionicons name="close" size={28} color="#9ca3af" />
              </TouchableOpacity>
            </View>

            <ScrollView showsVerticalScrollIndicator={false}>
              <Text style={styles.label}>Descrição</Text>
              <TextInput
                style={styles.input}
                placeholder="Ex: Salário, Almoço, etc."
                placeholderTextColor="#6b7280"
                value={descricao}
                onChangeText={setDescricao}
              />

              <Text style={styles.label}>Valor (R$)</Text>
              <TextInput
                style={styles.input}
                placeholder="0,00"
                placeholderTextColor="#6b7280"
                keyboardType="decimal-pad"
                value={valor}
                onChangeText={setValor}
              />

              <Text style={styles.label}>Categoria</Text>
              <View style={styles.categoriasContainer}>
                {categorias.map((cat) => (
                  <TouchableOpacity
                    key={cat}
                    style={[
                      styles.categoriaChip,
                      categoria === cat && styles.categoriaChipSelecionado,
                    ]}
                    onPress={() => setCategoria(cat)}
                  >
                    <Text
                      style={[
                        styles.categoriaTexto,
                        categoria === cat && styles.categoriaTextoSelecionado,
                      ]}
                    >
                      {cat}
                    </Text>
                  </TouchableOpacity>
                ))}
              </View>

              <TouchableOpacity
                style={[
                  styles.botaoSalvar,
                  tipoTransacao === 'receita' ? styles.botaoReceita : styles.botaoDespesa,
                ]}
                onPress={salvarTransacao}
              >
                <Text style={styles.botaoSalvarTexto}>Salvar Transação</Text>
              </TouchableOpacity>
            </ScrollView>
          </View>
        </View>
      </Modal>
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: '#111827',
    padding: 20,
  },
  saldoCard: {
    backgroundColor: '#1f2937',
    borderRadius: 16,
    padding: 24,
    alignItems: 'center',
    marginBottom: 20,
    borderWidth: 1,
    borderColor: '#374151',
  },
  saldoLabel: {
    color: '#9ca3af',
    fontSize: 16,
    marginBottom: 8,
  },
  saldoValor: {
    color: '#10b981',
    fontSize: 36,
    fontWeight: 'bold',
  },
  saldoNegativo: {
    color: '#ef4444',
  },
  resumoContainer: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    marginBottom: 20,
  },
  resumoCard: {
    flex: 1,
    backgroundColor: '#1f2937',
    borderRadius: 12,
    padding: 16,
    marginHorizontal: 5,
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
  resumoLabel: {
    color: '#9ca3af',
    fontSize: 12,
    marginTop: 8,
    marginBottom: 4,
  },
  resumoValor: {
    color: '#fff',
    fontSize: 18,
    fontWeight: 'bold',
  },
  acoesContainer: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    marginBottom: 20,
  },
  botaoAcao: {
    flex: 1,
    flexDirection: 'row',
    alignItems: 'center',
    justifyContent: 'center',
    padding: 16,
    borderRadius: 12,
    marginHorizontal: 5,
  },
  botaoReceita: {
    backgroundColor: '#10b981',
  },
  botaoDespesa: {
    backgroundColor: '#ef4444',
  },
  botaoTexto: {
    color: '#fff',
    fontSize: 16,
    fontWeight: 'bold',
    marginLeft: 8,
  },
  dicasContainer: {
    backgroundColor: '#1f2937',
    borderRadius: 12,
    padding: 20,
    borderWidth: 1,
    borderColor: '#374151',
  },
  dicasTitle: {
    color: '#fff',
    fontSize: 18,
    fontWeight: 'bold',
    marginBottom: 12,
  },
  dicasTexto: {
    color: '#9ca3af',
    fontSize: 14,
    lineHeight: 24,
  },
  modalOverlay: {
    flex: 1,
    backgroundColor: 'rgba(0, 0, 0, 0.8)',
    justifyContent: 'flex-end',
  },
  modalContent: {
    backgroundColor: '#1f2937',
    borderTopLeftRadius: 24,
    borderTopRightRadius: 24,
    padding: 24,
    maxHeight: '80%',
  },
  modalHeader: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    marginBottom: 24,
  },
  modalTitle: {
    color: '#fff',
    fontSize: 24,
    fontWeight: 'bold',
  },
  label: {
    color: '#fff',
    fontSize: 16,
    marginBottom: 8,
    fontWeight: '600',
  },
  input: {
    backgroundColor: '#374151',
    borderRadius: 8,
    padding: 12,
    color: '#fff',
    fontSize: 16,
    marginBottom: 16,
    borderWidth: 1,
    borderColor: '#4b5563',
  },
  categoriasContainer: {
    flexDirection: 'row',
    flexWrap: 'wrap',
    marginBottom: 24,
  },
  categoriaChip: {
    backgroundColor: '#374151',
    borderRadius: 20,
    paddingVertical: 8,
    paddingHorizontal: 16,
    margin: 4,
    borderWidth: 1,
    borderColor: '#4b5563',
  },
  categoriaChipSelecionado: {
    backgroundColor: '#3b82f6',
    borderColor: '#3b82f6',
  },
  categoriaTexto: {
    color: '#9ca3af',
    fontSize: 14,
  },
  categoriaTextoSelecionado: {
    color: '#fff',
    fontWeight: 'bold',
  },
  botaoSalvar: {
    padding: 16,
    borderRadius: 12,
    alignItems: 'center',
    marginTop: 8,
  },
  botaoSalvarTexto: {
    color: '#fff',
    fontSize: 18,
    fontWeight: 'bold',
  },
});
