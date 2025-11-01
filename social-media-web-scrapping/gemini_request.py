from google import genai
from google.genai import types
import json


def get_competitors_from_gemini(
    company_name,
    max_competitors=5,
    MODEL="gemini-2.5-flash",
    API_KEY="GEMINI_API_KEY_PLACEHOLDER",
) -> list[str]:
    """
    Use Gemini API to get a list of competitor companies

    Args:
        company_name: Name of the company
        max_competitors: Maximum number of competitors to return

    Returns:
        List of competitor company names
    """

    competitor_client = genai.Client(api_key=API_KEY)

    prompt = f"""Given the company "{company_name}", list its top {max_competitors} direct competitors.
        
Requirements:
- Only include well-known, direct competitors in the same industry
- If the company name have some well know abbreveations, include those as well
- Return ONLY a JSON array of company names, nothing else
- Format: ["Company1", "Company2", "Company3"]
- Do not include any explanation or additional text

Example for Tesla: ["Ford", "General Motors", "Volkswagen", "BMW", "Rivian"]
Example For Jio: ["Airtel", "Bharti Airtel", "Vodafone Idea", "Vi", "BSNL", "Tata Docomo", "Reliance Communications"]

Now provide the list for {company_name}:"""

    try:
        response = competitor_client.models.generate_content(
            model=MODEL,
            contents=[prompt],
            config=types.GenerateContentConfig(
                response_mime_type="application/json",
            ),
        )

        competitors_text = response.text.strip()

        # Try to parse the JSON response
        try:
            # Remove markdown code blocks if present
            if "```json" in competitors_text:
                competitors_text = (
                    competitors_text.split("```json")[1].split("```")[0].strip()
                )
            elif "```" in competitors_text:
                competitors_text = (
                    competitors_text.split("```")[1].split("```")[0].strip()
                )

            competitors = json.loads(competitors_text)
            print(
                f"Found {len(competitors)} competitors for {company_name}: {competitors}"
            )
            return competitors
        except json.JSONDecodeError as e:
            print(f"Failed to parse Gemini response as JSON: {competitors_text}")
            print(f"Error: {str(e)}")
            # Fallback: try to extract company names manually
            return []

    except Exception as e:
        print(f"Error getting competitors from Gemini: {str(e)}")
        return []


if __name__ == "__main__":
    get_competitors_from_gemini("Tesla", "YOUR_API_KEY")
