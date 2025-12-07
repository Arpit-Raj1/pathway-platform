"""
Content Extractor - Transformer-based key content extraction

Uses a question-answering model to extract relevant content from noisy web pages,
guided by the article title. This approach filters out ads, navigation, and other
noise by focusing on content that relates to the article's main topic.

Models supported:
- deepset/roberta-base-squad2 (default, balanced speed/quality)
- distilbert-base-cased-distilled-squad (faster, lighter)
- bert-large-uncased-whole-word-masking-finetuned-squad (higher quality, slower)
"""

import os
import re
import logging
import threading
from typing import Optional
import torch
from transformers import pipeline, AutoTokenizer, AutoModelForQuestionAnswering

logger = logging.getLogger(__name__)

# Configuration
EXTRACTOR_MODEL = os.environ.get('CONTENT_EXTRACTOR_MODEL', 'deepset/roberta-base-squad2')
EXTRACTOR_MAX_INPUT_LENGTH = int(os.environ.get('EXTRACTOR_MAX_INPUT_LENGTH', '4096'))
EXTRACTOR_MAX_ANSWER_LENGTH = int(os.environ.get('EXTRACTOR_MAX_ANSWER_LENGTH', '512'))
EXTRACTOR_STRIDE = int(os.environ.get('EXTRACTOR_STRIDE', '128'))
EXTRACTOR_TOP_K = int(os.environ.get('EXTRACTOR_TOP_K', '5'))  # Number of answer spans to consider
EXTRACTOR_MIN_SCORE = float(os.environ.get('EXTRACTOR_MIN_SCORE', '0.01'))  # Minimum confidence score
EXTRACTOR_BATCH_SIZE = int(os.environ.get('EXTRACTOR_BATCH_SIZE', '256'))

# Model cache
_extractor = None
_extractor_lock = threading.Lock()
_tokenizer = None


def _get_extractor():
    """Lazy-load the QA model for content extraction."""
    global _extractor, _tokenizer
    if _extractor is None:
        with _extractor_lock:
            if _extractor is None:
                device = 0 if torch.cuda.is_available() else -1
                logger.info(
                    f"Loading content extraction model {EXTRACTOR_MODEL} on {'GPU' if device == 0 else 'CPU'}"
                )
                _extractor = pipeline(
                    "question-answering",
                    model=EXTRACTOR_MODEL,
                    tokenizer=EXTRACTOR_MODEL,
                    device=device,
                )
                _tokenizer = AutoTokenizer.from_pretrained(EXTRACTOR_MODEL)
                logger.info(f"Content extractor loaded successfully")
    return _extractor, _tokenizer


def _split_into_chunks(text: str, max_length: int = 512, stride: int = 128) -> list[str]:
    """
    Split text into overlapping chunks for processing long documents.
    Uses sentence boundaries when possible for cleaner splits.
    """
    if not text:
        return []
    
    # Split by sentences first
    sentences = re.split(r'(?<=[.!?])\s+', text)
    
    chunks = []
    current_chunk = []
    current_length = 0
    
    for sentence in sentences:
        sentence_length = len(sentence.split())
        
        if current_length + sentence_length > max_length:
            if current_chunk:
                chunks.append(' '.join(current_chunk))
                # Keep some sentences for overlap
                overlap_sentences = []
                overlap_length = 0
                for s in reversed(current_chunk):
                    s_len = len(s.split())
                    if overlap_length + s_len <= stride:
                        overlap_sentences.insert(0, s)
                        overlap_length += s_len
                    else:
                        break
                current_chunk = overlap_sentences
                current_length = overlap_length
            
        current_chunk.append(sentence)
        current_length += sentence_length
    
    if current_chunk:
        chunks.append(' '.join(current_chunk))
    
    return chunks if chunks else [text[:max_length * 5]]  # Fallback


def _generate_extraction_questions(title: str) -> list[str]:
    """
    Generate questions based on the title to extract relevant content.
    These questions guide the QA model to find the most relevant passages.
    """
    if not title:
        return ["What is the main story about?"]
    
    # Clean title for question generation
    title_clean = title.strip().rstrip('.!?')
    
    questions = [
        f"What is the main content about {title_clean}?",
        f"What are the key details about {title_clean}?",
        f"What happened regarding {title_clean}?",
        "What is the main story or news?",
        "What are the key facts and details?",
    ]
    
    # Add title-specific questions based on common news patterns
    title_lower = title.lower()
    
    if any(word in title_lower for word in ['announce', 'launch', 'release', 'introduce']):
        questions.append(f"What was announced or launched?")
        questions.append(f"What are the details of the announcement?")
    
    if any(word in title_lower for word in ['report', 'study', 'research', 'survey']):
        questions.append(f"What did the report or study find?")
        questions.append(f"What are the key findings?")
    
    if any(word in title_lower for word in ['deal', 'acquire', 'merger', 'buy', 'sell']):
        questions.append(f"What are the details of the deal?")
        questions.append(f"Who is involved in the transaction?")
    
    if any(word in title_lower for word in ['rise', 'fall', 'surge', 'drop', 'increase', 'decrease']):
        questions.append(f"What caused the change?")
        questions.append(f"What are the numbers or statistics?")
    
    if any(word in title_lower for word in ['says', 'said', 'claims', 'warns', 'predicts']):
        questions.append(f"What was said or claimed?")
        questions.append(f"Who made the statement?")
    
    return questions[:6]  # Limit to top 6 questions


def _score_text_relevance(text: str, title: str) -> float:
    """
    Score how relevant a text segment is to the title.
    Uses simple word overlap as a heuristic.
    """
    if not text or not title:
        return 0.0
    
    title_words = set(re.findall(r'\b\w{3,}\b', title.lower()))
    text_words = set(re.findall(r'\b\w{3,}\b', text.lower()))
    
    if not title_words:
        return 0.5  # Neutral if no title words
    
    overlap = len(title_words & text_words)
    return overlap / len(title_words)


def extract_key_content(title: str, content: str) -> str:
    """
    Extract key content from noisy web page text using the title as guidance.
    
    Args:
        title: Article title to guide extraction
        content: Raw/cleaned content from web scraping
        
    Returns:
        Extracted key content relevant to the article topic
    """
    if not content:
        return ""
    
    if not title:
        # Without a title, just return the first substantial portion
        return content[:2000].strip()
    
    # Truncate very long content
    content = content[:EXTRACTOR_MAX_INPUT_LENGTH * 3]
    
    try:
        extractor, tokenizer = _get_extractor()
        
        # Generate questions based on title
        questions = _generate_extraction_questions(title)
        
        # Split content into chunks if too long
        chunks = _split_into_chunks(content, max_length=400, stride=EXTRACTOR_STRIDE)
        
        # Collect all answer spans
        all_answers = []
        
        for question in questions[:3]:  # Use top 3 questions for efficiency
            for chunk in chunks[:8]:  # Limit chunks for efficiency
                try:
                    result = extractor(
                        question=question,
                        context=chunk,
                        max_answer_len=EXTRACTOR_MAX_ANSWER_LENGTH,
                        handle_impossible_answer=True,
                    )
                    
                    # QA pipeline returns a dict with 'score', 'start', 'end', 'answer'
                    if result and isinstance(result, dict):
                        score = result.get('score', 0)
                        if score > EXTRACTOR_MIN_SCORE:
                            answer = result.get('answer', '').strip()
                            if answer and len(answer) > 20:  # Filter very short answers
                                all_answers.append({
                                    'text': answer,
                                    'score': score,
                                    'relevance': _score_text_relevance(answer, title),
                                    'start': result.get('start', 0),
                                })
                except Exception as e:
                    logger.debug(f"QA extraction error for chunk: {e}")
                    continue
        
        if not all_answers:
            # Fallback: return content with highest relevance to title
            return _fallback_extraction(title, content)
        
        return _aggregate_answers(all_answers, title, content)
        
    except Exception as e:
        logger.error(f"Content extraction failed: {e}")
        return _fallback_extraction(title, content)


def _aggregate_answers(all_answers: list, title: str, content: str) -> str:
    """
    Aggregate and deduplicate answers from QA model.
    """
    if not all_answers:
        return _fallback_extraction(title, content)

    # Sort by combined score (QA score + title relevance)
    all_answers.sort(key=lambda x: x['score'] * 0.6 + x['relevance'] * 0.4, reverse=True)
    
    # Deduplicate and combine top answers
    seen_texts = set()
    extracted_parts = []
    total_length = 0
    max_length = 1500  # Target output length
    
    for answer in all_answers:
        text = answer['text']
        # Check for substantial overlap with existing extractions
        text_words = set(text.lower().split())
        is_duplicate = any(
            len(text_words & set(seen.lower().split())) / max(len(text_words), 1) > 0.7
            for seen in seen_texts
        )
        
        if not is_duplicate and total_length + len(text) < max_length:
            extracted_parts.append(text)
            seen_texts.add(text)
            total_length += len(text)
    
    if extracted_parts:
        # Join with proper spacing
        result = ' '.join(extracted_parts)
        # Clean up any artifacts
        result = re.sub(r'\s+', ' ', result).strip()
        return result
    
    return _fallback_extraction(title, content)


def _fallback_extraction(title: str, content: str) -> str:
    """
    Fallback extraction when QA model fails.
    Uses sentence scoring based on title relevance.
    """
    if not content:
        return ""
    
    # Split into sentences
    sentences = re.split(r'(?<=[.!?])\s+', content)
    
    if not sentences:
        return content[:1000]
    
    # Score sentences by relevance to title
    scored_sentences = []
    for sentence in sentences:
        if len(sentence) > 30:  # Filter very short sentences
            score = _score_text_relevance(sentence, title)
            scored_sentences.append((sentence, score))
    
    # Sort by score and take top sentences
    scored_sentences.sort(key=lambda x: x[1], reverse=True)
    
    # Build result from top sentences, maintaining some order
    top_sentences = scored_sentences[:10]
    # Re-sort by original position for coherence
    sentence_positions = {s: i for i, s in enumerate(sentences)}
    top_sentences.sort(key=lambda x: sentence_positions.get(x[0], 999))
    
    result = ' '.join(s[0] for s in top_sentences)
    return result[:1500]


def batch_extract_content(titles: list[str], contents: list[str]) -> list[str]:
    """
    Batch content extraction for multiple articles using optimized pipeline batching.
    """
    if not titles or not contents:
        return []
    
    batch_size = len(titles)
    logger.info(f"Batch extracting key content from {batch_size} articles")
    
    try:
        extractor, _ = _get_extractor()
        
        # 1. Prepare inputs
        all_inputs = []
        article_metadata = [] 
        
        for i, (title, content) in enumerate(zip(titles, contents)):
            if not content:
                article_metadata.append({'skip': True, 'reason': 'empty'})
                continue
                
            if not title:
                 article_metadata.append({'skip': True, 'reason': 'no_title', 'content': content})
                 continue

            # Truncate content
            content_truncated = content[:EXTRACTOR_MAX_INPUT_LENGTH * 3]
            
            questions = _generate_extraction_questions(title)
            chunks = _split_into_chunks(content_truncated, max_length=400, stride=EXTRACTOR_STRIDE)
            
            # Limit questions and chunks as in original code
            questions = questions[:3]
            chunks = chunks[:8]
            
            article_inputs_start_idx = len(all_inputs)
            
            for question in questions:
                for chunk in chunks:
                    all_inputs.append({'question': question, 'context': chunk})
            
            article_metadata.append({
                'skip': False,
                'title': title,
                'content': content,
                'start_idx': article_inputs_start_idx,
                'count': len(questions) * len(chunks)
            })

        # 2. Run pipeline in batch
        pipeline_results = []
        if all_inputs:
            logger.info(f"Running QA pipeline on {len(all_inputs)} items")
            try:
                # Pass list of dicts directly to pipeline
                pipeline_results = extractor(
                    all_inputs, 
                    batch_size=EXTRACTOR_BATCH_SIZE, 
                    max_answer_len=EXTRACTOR_MAX_ANSWER_LENGTH,
                    handle_impossible_answer=True
                )
            except Exception as e:
                logger.error(f"Batch pipeline execution failed: {e}")
                pipeline_results = [None] * len(all_inputs)

        # 3. Process results
        final_results = [""] * batch_size
        
        for i, meta in enumerate(article_metadata):
            if meta.get('skip'):
                if meta.get('reason') == 'no_title':
                     final_results[i] = meta['content'][:2000].strip()
                else:
                     final_results[i] = ""
                continue
                
            start = meta['start_idx']
            count = meta['count']
            article_results = pipeline_results[start : start + count]
            
            # Aggregate answers for this article
            all_answers = []
            title = meta['title']
            
            for res in article_results:
                if res and isinstance(res, dict):
                    score = res.get('score', 0)
                    if score > EXTRACTOR_MIN_SCORE:
                        answer = res.get('answer', '').strip()
                        if answer and len(answer) > 20:
                            all_answers.append({
                                'text': answer,
                                'score': score,
                                'relevance': _score_text_relevance(answer, title),
                                'start': res.get('start', 0),
                            })
            
            final_results[i] = _aggregate_answers(all_answers, title, meta['content'])
            
            if (i + 1) % 10 == 0:
                logger.info(f"Processed {i + 1}/{batch_size} articles")

        logger.info(f"Batch content extraction completed: {batch_size} articles processed")
        return final_results
        
    except Exception as e:
        logger.error(f"Batch extraction failed completely: {e}")
        # Fallback to sequential processing or simple fallback
        results = []
        for title, content in zip(titles, contents):
             results.append(_fallback_extraction(title, content))
        return results


# Alternative: Sentence Transformer based extraction for semantic similarity
_sentence_model = None
_sentence_model_lock = threading.Lock()


def _get_sentence_model():
    """Lazy-load sentence transformer for semantic similarity."""
    global _sentence_model
    if _sentence_model is None:
        with _sentence_model_lock:
            if _sentence_model is None:
                from sentence_transformers import SentenceTransformer
                model_name = os.environ.get(
                    'SENTENCE_MODEL', 
                    'sentence-transformers/all-MiniLM-L6-v2'
                )
                logger.info(f"Loading sentence model {model_name}")
                _sentence_model = SentenceTransformer(model_name)
                logger.info(f"Sentence model loaded successfully")
    return _sentence_model


def extract_by_semantic_similarity(title: str, content: str, top_k: int = 10) -> str:
    """
    Alternative extraction using sentence embeddings and semantic similarity.
    Finds sentences most semantically similar to the title.
    
    Args:
        title: Article title
        content: Article content
        top_k: Number of top sentences to extract
        
    Returns:
        Extracted content from most relevant sentences
    """
    if not content:
        return ""
    
    if not title:
        return content[:1500]
    
    try:
        import numpy as np
        model = _get_sentence_model()
        
        # Split content into sentences
        sentences = re.split(r'(?<=[.!?])\s+', content)
        sentences = [s.strip() for s in sentences if len(s.strip()) > 30]
        
        if not sentences:
            return content[:1500]
        
        # Encode title and sentences
        title_embedding = model.encode([title])[0]
        sentence_embeddings = model.encode(sentences)
        
        # Calculate cosine similarities
        similarities = np.dot(sentence_embeddings, title_embedding) / (
            np.linalg.norm(sentence_embeddings, axis=1) * np.linalg.norm(title_embedding)
        )
        
        # Get top-k most similar sentences
        top_indices = np.argsort(similarities)[-top_k:][::-1]
        
        # Re-sort by original position for coherence
        top_indices = sorted(top_indices)
        
        # Combine selected sentences
        extracted = ' '.join(sentences[i] for i in top_indices)
        
        return extracted[:1500]
        
    except Exception as e:
        logger.error(f"Semantic extraction failed: {e}")
        return _fallback_extraction(title, content)
