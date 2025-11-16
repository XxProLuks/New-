import React, { createContext, useState, useEffect, useContext } from 'react';
import AsyncStorage from '@react-native-async-storage/async-storage';

const FinancasContext = createContext();

export const useFinancas = () => {
  const context = useContext(FinancasContext);
  if (!context) {
    throw new Error('useFinancas deve ser usado dentro de FinancasProvider');
  }
  return context;
};

export const FinancasProvider = ({ children }) => {
  const [transacoes, setTransacoes] = useState([]);
  const [saldo, setSaldo] = useState(0);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    carregarDados();
  }, []);

  useEffect(() => {
    calcularSaldo();
    salvarDados();
  }, [transacoes]);

  const carregarDados = async () => {
    try {
      const dadosSalvos = await AsyncStorage.getItem('@financas_transacoes');
      if (dadosSalvos) {
        setTransacoes(JSON.parse(dadosSalvos));
      }
    } catch (error) {
      console.error('Erro ao carregar dados:', error);
    } finally {
      setLoading(false);
    }
  };

  const salvarDados = async () => {
    try {
      await AsyncStorage.setItem('@financas_transacoes', JSON.stringify(transacoes));
    } catch (error) {
      console.error('Erro ao salvar dados:', error);
    }
  };

  const calcularSaldo = () => {
    const total = transacoes.reduce((acc, transacao) => {
      return transacao.tipo === 'receita' ? acc + transacao.valor : acc - transacao.valor;
    }, 0);
    setSaldo(total);
  };

  const adicionarTransacao = (transacao) => {
    const novaTransacao = {
      id: Date.now().toString(),
      data: new Date().toISOString(),
      ...transacao,
    };
    setTransacoes([novaTransacao, ...transacoes]);
  };

  const removerTransacao = (id) => {
    setTransacoes(transacoes.filter(t => t.id !== id));
  };

  const obterReceitasMes = () => {
    const mesAtual = new Date().getMonth();
    const anoAtual = new Date().getFullYear();
    
    return transacoes
      .filter(t => {
        const dataTransacao = new Date(t.data);
        return t.tipo === 'receita' && 
               dataTransacao.getMonth() === mesAtual && 
               dataTransacao.getFullYear() === anoAtual;
      })
      .reduce((acc, t) => acc + t.valor, 0);
  };

  const obterDespesasMes = () => {
    const mesAtual = new Date().getMonth();
    const anoAtual = new Date().getFullYear();
    
    return transacoes
      .filter(t => {
        const dataTransacao = new Date(t.data);
        return t.tipo === 'despesa' && 
               dataTransacao.getMonth() === mesAtual && 
               dataTransacao.getFullYear() === anoAtual;
      })
      .reduce((acc, t) => acc + t.valor, 0);
  };

  const obterTransacoesPorCategoria = () => {
    const categorias = {};
    
    transacoes.forEach(t => {
      if (!categorias[t.categoria]) {
        categorias[t.categoria] = {
          total: 0,
          quantidade: 0,
          tipo: t.tipo,
        };
      }
      categorias[t.categoria].total += t.valor;
      categorias[t.categoria].quantidade += 1;
    });

    return categorias;
  };

  const obterDadosGrafico = () => {
    const ultimos6Meses = [];
    const hoje = new Date();
    
    for (let i = 5; i >= 0; i--) {
      const data = new Date(hoje.getFullYear(), hoje.getMonth() - i, 1);
      const mes = data.toLocaleDateString('pt-BR', { month: 'short' });
      
      const receitas = transacoes
        .filter(t => {
          const dataTransacao = new Date(t.data);
          return t.tipo === 'receita' && 
                 dataTransacao.getMonth() === data.getMonth() && 
                 dataTransacao.getFullYear() === data.getFullYear();
        })
        .reduce((acc, t) => acc + t.valor, 0);
      
      const despesas = transacoes
        .filter(t => {
          const dataTransacao = new Date(t.data);
          return t.tipo === 'despesa' && 
                 dataTransacao.getMonth() === data.getMonth() && 
                 dataTransacao.getFullYear() === data.getFullYear();
        })
        .reduce((acc, t) => acc + t.valor, 0);
      
      ultimos6Meses.push({
        mes,
        receitas,
        despesas,
      });
    }
    
    return ultimos6Meses;
  };

  return (
    <FinancasContext.Provider
      value={{
        transacoes,
        saldo,
        loading,
        adicionarTransacao,
        removerTransacao,
        obterReceitasMes,
        obterDespesasMes,
        obterTransacoesPorCategoria,
        obterDadosGrafico,
      }}
    >
      {children}
    </FinancasContext.Provider>
  );
};
