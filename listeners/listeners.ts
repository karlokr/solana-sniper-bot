import { LIQUIDITY_STATE_LAYOUT_V4, MAINNET_PROGRAM_ID, MARKET_STATE_LAYOUT_V3, Token } from '@raydium-io/raydium-sdk';
import bs58 from 'bs58';
import { Connection, PublicKey } from '@solana/web3.js';
import { TOKEN_PROGRAM_ID } from '@solana/spl-token';
import { EventEmitter } from 'events';
import { logger } from '../helpers';

export class Listeners extends EventEmitter {
  private subscriptions: number[] = [];
  private config: {
    walletPublicKey: PublicKey;
    quoteToken: Token;
    autoSell: boolean;
    cacheNewMarkets: boolean;
  } | undefined;
  private reconnecting = false;

  constructor(private readonly connection: Connection) {
    super();
    this.monitorConnection();
  }

  private monitorConnection() {
    // @ts-ignore - _rpcWebSocket is internal but necessary for reconnection
    const ws = this.connection._rpcWebSocket;
    if (ws) {
      ws.on('close', () => {
        if (!this.reconnecting) {
          logger.warn('⚠️ WebSocket connection closed, attempting to reconnect...');
          this.reconnect();
        }
      });
    }
  }

  private async reconnect() {
    if (this.reconnecting || !this.config) return;
    this.reconnecting = true;

    try {
      // Clear old subscriptions
      this.subscriptions = [];

      // Wait a moment before reconnecting
      await new Promise((resolve) => setTimeout(resolve, 3000));

      logger.info('🔄 Reconnecting WebSocket subscriptions...');
      await this.start(this.config);
      logger.info('✅ WebSocket reconnected successfully');
    } catch (error) {
      logger.error({ error }, '❌ Failed to reconnect, retrying in 5s...');
      setTimeout(() => this.reconnect(), 5000);
    } finally {
      this.reconnecting = false;
    }
  }

  public async start(config: {
    walletPublicKey: PublicKey;
    quoteToken: Token;
    autoSell: boolean;
    cacheNewMarkets: boolean;
  }) {
    this.config = config;

    if (config.cacheNewMarkets) {
      console.log('📚 Subscribing to OpenBook markets...');
      const openBookSubscription = await this.subscribeToOpenBookMarkets(config);
      this.subscriptions.push(openBookSubscription);
      console.log('✅ Subscribed to OpenBook markets');
    }

    console.log('🏊 Subscribing to Raydium pools...');
    const raydiumSubscription = await this.subscribeToRaydiumPools(config);
    this.subscriptions.push(raydiumSubscription);
    console.log('✅ Subscribed to Raydium pools - listening for new ' + config.quoteToken.symbol + ' pools');

    if (config.autoSell) {
      console.log('👛 Subscribing to wallet changes...');
      const walletSubscription = await this.subscribeToWalletChanges(config);
      this.subscriptions.push(walletSubscription);
      console.log('✅ Subscribed to wallet changes');
    }
  }

  private async subscribeToOpenBookMarkets(config: { quoteToken: Token }) {
    return this.connection.onProgramAccountChange(
      MAINNET_PROGRAM_ID.OPENBOOK_MARKET,
      async (updatedAccountInfo) => {
        this.emit('market', updatedAccountInfo);
      },
      this.connection.commitment,
      [
        { dataSize: MARKET_STATE_LAYOUT_V3.span },
        {
          memcmp: {
            offset: MARKET_STATE_LAYOUT_V3.offsetOf('quoteMint'),
            bytes: config.quoteToken.mint.toBase58(),
          },
        },
      ],
    );
  }

  private async subscribeToRaydiumPools(config: { quoteToken: Token }) {
    return this.connection.onProgramAccountChange(
      MAINNET_PROGRAM_ID.AmmV4,
      async (updatedAccountInfo) => {
        this.emit('pool', updatedAccountInfo);
      },
      this.connection.commitment,
      [
        { dataSize: LIQUIDITY_STATE_LAYOUT_V4.span },
        {
          memcmp: {
            offset: LIQUIDITY_STATE_LAYOUT_V4.offsetOf('quoteMint'),
            bytes: config.quoteToken.mint.toBase58(),
          },
        },
        {
          memcmp: {
            offset: LIQUIDITY_STATE_LAYOUT_V4.offsetOf('marketProgramId'),
            bytes: MAINNET_PROGRAM_ID.OPENBOOK_MARKET.toBase58(),
          },
        },
        {
          memcmp: {
            offset: LIQUIDITY_STATE_LAYOUT_V4.offsetOf('status'),
            bytes: bs58.encode([6, 0, 0, 0, 0, 0, 0, 0]),
          },
        },
      ],
    );
  }

  private async subscribeToWalletChanges(config: { walletPublicKey: PublicKey }) {
    return this.connection.onProgramAccountChange(
      TOKEN_PROGRAM_ID,
      async (updatedAccountInfo) => {
        this.emit('wallet', updatedAccountInfo);
      },
      this.connection.commitment,
      [
        {
          dataSize: 165,
        },
        {
          memcmp: {
            offset: 32,
            bytes: config.walletPublicKey.toBase58(),
          },
        },
      ],
    );
  }

  public async stop() {
    for (let i = this.subscriptions.length - 1; i >= 0; --i) {
      const subscription = this.subscriptions[i];
      await this.connection.removeAccountChangeListener(subscription);
      this.subscriptions.splice(i, 1);
    }
  }
}
