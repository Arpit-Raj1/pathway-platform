import torch.nn as nn

class OptimizedStockGRU(nn.Module):
    def __init__(self, num_features, hidden_size=64, dense_size=32, num_layers=2, dropout_prob=0.4):
        super(OptimizedStockGRU, self).__init__()
        
        self.lstm = nn.GRU(
            input_size=num_features,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout_prob if num_layers > 1 else 0
        )
        
        self.batch_norm = nn.BatchNorm1d(hidden_size)
        
        self.classifier = nn.Sequential(
            nn.Linear(hidden_size, dense_size),
            nn.LeakyReLU(0.01),
            nn.BatchNorm1d(dense_size),
            nn.Dropout(dropout_prob),
            nn.Linear(dense_size, 1)
        )
    
    def forward(self, x):
        output, h_n = self.lstm(x)
        final_state = h_n[-1] 
        normalized_state = self.batch_norm(final_state)
        
        return self.classifier(normalized_state)
