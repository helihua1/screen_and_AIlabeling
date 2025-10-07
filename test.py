from openai import OpenAI  # 导入 OpenAI 的官方库
def main():
    client = OpenAI(
        api_key='sk-422aa260c2724c9cb8fce5e60e17b924',
        base_url="https://api.deepseek.com")

    response = client.chat.completions.create(
        model="deepseek-chat",
        messages=[
            {"role": "system", "content": "You are a helpful assistant"},
            {"role": "user", "content": "Hello"},
        ],
        stream=False
    )

    print(response.choices[0].message.content)
if __name__ == "__main__":
    main()