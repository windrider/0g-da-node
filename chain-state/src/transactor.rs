use anyhow::{anyhow, bail, Result};

use chain_utils::DefaultMiddleware;
use ethers::types::H160;
use ethers::{
    providers::Middleware,
    signers::{LocalWallet, Signer},
    types::{TransactionRequest, transaction::eip2718::TypedTransaction, U256},
};

#[derive(Debug, Clone)]
pub enum TransactionInfo {
    RegisterSigner(H160),
    RegisterEpoch(H160, u64),
}

pub struct Transactor {
    signer: LocalWallet,
    client: DefaultMiddleware,
}

impl Transactor {
    pub fn new(middleware: DefaultMiddleware) -> Result<Self> {
        Ok(Self {
            signer: middleware.signer().clone(),
            client: middleware,
        })
    }

    pub fn signer_address(&self) -> H160 {
        self.signer.address()
    }

    // return continue(true) or break(false)
    fn handle_send_error(&self, e_str: &str, tx_info: TransactionInfo) -> bool {
        if e_str.contains("max fee per gas less than block base fee") {
            info!("gas price too low, resending..");
            return true;
        }
        if e_str.contains("insufficient funds for transfer") {
            warn!(
                "sender {:?} balance is insufficient.",
                self.signer.address()
            );
            return false;
        }
        info!(
            "transaction {:?} will revert: {:?}, skipped.",
            tx_info, e_str,
        );
        false
    }

    pub async fn send(
        &self,
        tx_no_sender: TransactionRequest,
        tx_info: TransactionInfo,
    ) -> Result<bool> {
        eprintln!("[TRANSACTOR] send() called, tx_info={:?}", tx_info);
        let mut tx = tx_no_sender.clone().from(self.signer.address());
        eprintln!("[TRANSACTOR] tx created: from={:?}, to={:?}", tx.from, tx.to);
        
        // Check balance before sending
        let sender_address = self.signer.address();
        match self.client.get_balance(sender_address, None).await {
            Ok(balance) => {
                eprintln!("[TRANSACTOR] Sender address: {:?}", sender_address);
                eprintln!("[TRANSACTOR] Current balance: {} wei ({} CFX)", balance, balance.as_u128() as f64 / 1e18);
            }
            Err(e) => {
                eprintln!("[TRANSACTOR] Failed to get balance for {:?}: {:?}", sender_address, e);
            }
        }
        
        // Force legacy transaction (Type 0) for Conflux compatibility
        if tx.gas_price.is_none() {
            let gas_price = self.client.get_gas_price().await
                .map_err(|e| anyhow!("Failed to get gas price: {:?}", e))?;
            tx.gas_price = Some(gas_price);
            eprintln!("[TRANSACTOR] Gas price: {} wei", gas_price);
        }
        
        // Estimate gas if not set
        if tx.gas.is_none() {
            match self.client.estimate_gas(&TypedTransaction::Legacy(tx.clone()), None).await {
                Ok(gas) => {
                    tx.gas = Some(gas);
                    eprintln!("[TRANSACTOR] Estimated gas: {}", gas);
                }
                Err(e) => {
                    eprintln!("[TRANSACTOR] Failed to estimate gas: {:?}", e);
                    tx.gas = Some(U256::from(65_000_000u64));
                    eprintln!("[TRANSACTOR] Using fallback gas: {}", tx.gas.unwrap());
                }
            }
        }
        if tx.gas.is_none() {
            tx.gas = Some(U256::from(21_000u64));
        }
        
        // Calculate total cost
        if let (Some(gas), Some(gas_price)) = (tx.gas, tx.gas_price) {
            let total_cost = gas.saturating_mul(gas_price);
            eprintln!("[TRANSACTOR] Total transaction cost: {} wei ({} CFX)", total_cost, total_cost.as_u128() as f64 / 1e18);
        }
        
        // Convert to TypedTransaction::Legacy to force Type 0 transaction
        let typed_tx = TypedTransaction::Legacy(tx);
        
        eprintln!("[TRANSACTOR] Sending Type 0 transaction: from={:?}, to={:?}", 
                  typed_tx.from(), typed_tx.to());
        
        loop {
            match self.client.send_transaction(typed_tx.clone(), None).await {
                Ok(pending_tx) => {
                    let hash = pending_tx.tx_hash();
                    info!(
                        "new transaction sent with hash {:?}, tx_info: {:?}",
                        hash, tx_info,
                    );
                    let mut status = 2;
                    match pending_tx.await {
                        Ok(maybe_receipt) => {
                            if let Some(receipt) = maybe_receipt {
                                if let Some(x) = receipt.status {
                                    status = x.as_u32();
                                }
                            }
                        }
                        Err(e) => {
                            info!("transaction {:?} error: {:?}", hash, e);
                        }
                    }
                    match status {
                        0 => {
                            info!("transaction {:?} failed.", hash);
                            return Ok(false);
                        }
                        1 => {
                            info!("transaction {:?} success.", hash)
                        }
                        2 => {
                            info!("transaction {:?} confirmed, status unknown.", hash)
                        }
                        _ => {}
                    }
                    return Ok(true);
                }
                Err(e) => {
                    let e_str = e.to_string();
                    if self.handle_send_error(&e_str, tx_info.clone()) {
                        continue;
                    } else {
                        bail!(anyhow!(e_str));
                    }
                }
            }
        }
    }
}
