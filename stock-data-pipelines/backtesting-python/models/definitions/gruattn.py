import torch
import torch.nn as nn
import torch.nn.functional as F

class FlashSelfAttention(nn.Module):
    def __init__(self, embed_dim, num_heads, dropout=0.0):
        super().__init__()
        self.embed_dim = embed_dim
        self.num_heads = num_heads
        self.head_dim = embed_dim // num_heads
        
        assert self.head_dim * num_heads == embed_dim, "embed_dim must be divisible by num_heads"

        self.qkv_proj = nn.Linear(embed_dim, 3 * embed_dim)
        
        self.out_proj = nn.Linear(embed_dim, embed_dim)
        self.dropout = dropout

    def forward(self, x):
        batch_size, seq_len, _ = x.shape

        qkv = self.qkv_proj(x)

        qkv = qkv.reshape(batch_size, seq_len, 3, self.num_heads, self.head_dim)

        qkv = qkv.permute(2, 0, 3, 1, 4)
        
        q, k, v = qkv[0], qkv[1], qkv[2]

        attn_output = F.scaled_dot_product_attention(
            q, k, v, 
            dropout_p=self.dropout if self.training else 0.0,
            is_causal=False 
        )

        attn_output = attn_output.transpose(1, 2)
        
        attn_output = attn_output.reshape(batch_size, seq_len, self.embed_dim)

        return self.out_proj(attn_output)

class OptimizedStockGRUAttention(nn.Module):
    def __init__(self, num_features, hidden_size=128, dense_size=64, num_layers=2, dropout_prob=0.3, num_heads=4):
        super(OptimizedStockGRUAttention, self).__init__()
        
        self.hidden_size = hidden_size
        
        self.gru = nn.GRU(
            input_size=num_features,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout_prob if num_layers > 1 else 0
        )
        
        self.flash_attention = FlashSelfAttention(
            embed_dim=hidden_size,
            num_heads=num_heads,
            dropout=dropout_prob
        )
        
        self.layer_norm = nn.LayerNorm(hidden_size)
        self.classifier = nn.Sequential(
            nn.Linear(hidden_size, dense_size),
            nn.LeakyReLU(0.01),
            nn.BatchNorm1d(dense_size),
            nn.Dropout(dropout_prob),
            nn.Linear(dense_size, 1)
        )
    
    def forward(self, x):
        gru_out, _ = self.gru(x)
        attn_out = self.flash_attention(gru_out)
        
        x = self.layer_norm(gru_out + attn_out)
        
        x = torch.mean(x, dim=1) 
        
        return self.classifier(x)